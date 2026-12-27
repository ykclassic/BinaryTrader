"""Deriv adapter tests with a deterministic in-memory WebSocket server."""
import asyncio
import json
from collections.abc import AsyncIterator
from typing import Any

import anyio
import pytest
from websockets.exceptions import ConnectionClosedError
from websockets.frames import Close

from app.brokers.deriv import adapter as adapter_module
from app.brokers.deriv.adapter import DerivMarketDataAdapter
from app.brokers.deriv.normalizers import normalize_error
from app.domain.errors import BrokerAdapterError


class FakeWebSocket:
    def __init__(self) -> None:
        self.messages: asyncio.Queue[str | Exception | None] = asyncio.Queue()
        self.sent: list[dict[str, Any]] = []

    def __aiter__(self) -> AsyncIterator[str]:
        return self._iterate()

    async def _iterate(self) -> AsyncIterator[str]:
        while True:
            item = await self.messages.get()
            if item is None:
                return
            if isinstance(item, Exception):
                raise item
            yield item

    async def send(self, raw: str) -> None:
        request = json.loads(raw)
        self.sent.append(request)
        request_id = request["req_id"]
        if "active_symbols" in request:
            response = {
                "req_id": request_id,
                "msg_type": "active_symbols",
                "active_symbols": [
                    {
                        "underlying_symbol": "1HZ100V",
                        "underlying_symbol_name": "Volatility 100 Index",
                        "market": "synthetic_index",
                        "is_trading_suspended": 0,
                    }
                ],
            }
        elif "contracts_for" in request:
            response = {
                "req_id": request_id,
                "msg_type": "contracts_for",
                "contracts_for": {"available": [{"contract_type": "CALL"}]},
            }
        elif "ticks_history" in request:
            response = {
                "req_id": request_id,
                "msg_type": "history",
                "history": {"prices": ["1.20", "1.21"], "times": [1767225600, 1767225601]},
            }
        elif "ticks" in request:
            response = {
                "req_id": request_id,
                "msg_type": "tick",
                "tick": {"symbol": request["ticks"], "quote": "1.25", "epoch": 1767225602},
                "subscription": {"id": "sub-1"},
            }
        elif "ping" in request:
            response = {"req_id": request_id, "msg_type": "ping", "ping": 1}
        elif "forget" in request:
            response = {"req_id": request_id, "msg_type": "forget", "forget": 1}
        else:
            response = {"req_id": request_id, "error": {"code": "InvalidRequest", "message": "bad"}}
        await self.messages.put(json.dumps(response))

    async def close(self) -> None:
        await self.messages.put(None)

@pytest.fixture
def fake_socket(monkeypatch: pytest.MonkeyPatch) -> FakeWebSocket:
    socket = FakeWebSocket()

    async def fake_connect(*args: Any, **kwargs: Any) -> FakeWebSocket:
        del args, kwargs
        return socket

    monkeypatch.setattr(adapter_module, "connect", fake_connect)
    return socket

@pytest.mark.asyncio
async def test_deriv_adapter_discovers_active_instruments(fake_socket: FakeWebSocket) -> None:
    adapter = DerivMarketDataAdapter()
    instruments = await adapter.list_active_instruments()
    assert instruments[0].provider == "deriv"
    assert instruments[0].symbol == "1HZ100V"
    assert fake_socket.sent[0]["active_symbols"] == "full"
    await adapter.close()

@pytest.mark.asyncio
async def test_deriv_adapter_rejects_empty_active_symbol_list(fake_socket: FakeWebSocket) -> None:
    adapter = DerivMarketDataAdapter()

    async def empty_symbols(payload: dict[str, Any]) -> dict[str, Any]:
        del payload
        return {"active_symbols": []}

    adapter._request = empty_symbols  # type: ignore[method-assign]
    with pytest.raises(BrokerAdapterError, match="empty"):
        await adapter.list_active_instruments()
    await adapter.close()

@pytest.mark.asyncio
async def test_deriv_adapter_rejects_malformed_active_symbol_record(
    fake_socket: FakeWebSocket,
) -> None:
    adapter = DerivMarketDataAdapter()

    async def malformed_symbols(payload: dict[str, Any]) -> dict[str, Any]:
        del payload
        return {"active_symbols": [{"underlying_symbol": ""}]}

    adapter._request = malformed_symbols  # type: ignore[method-assign]
    with pytest.raises(BrokerAdapterError, match="record at index 0"):
        await adapter.list_active_instruments()
    await adapter.close()

@pytest.mark.asyncio
async def test_deriv_adapter_maps_per_symbol_contract_types(fake_socket: FakeWebSocket) -> None:
    adapter = DerivMarketDataAdapter()
    capabilities = await adapter.get_contract_capabilities("1HZ100V")
    assert capabilities[0].symbol == "1HZ100V"
    assert capabilities[0].contract_type == "call"
    assert capabilities[0].expiry_seconds is None
    await adapter.close()

@pytest.mark.asyncio
async def test_deriv_adapter_reads_historical_ticks(fake_socket: FakeWebSocket) -> None:
    adapter = DerivMarketDataAdapter()
    ticks = await adapter.get_historical_ticks("1HZ100V", count=2)
    assert [str(tick.quote) for tick in ticks] == ["1.20", "1.21"]
    assert fake_socket.sent[0]["style"] == "ticks"
    await adapter.close()

@pytest.mark.asyncio
async def test_deriv_adapter_streams_initial_tick(fake_socket: FakeWebSocket) -> None:
    adapter = DerivMarketDataAdapter()
    stream = adapter.subscribe_ticks("1HZ100V")
    tick = await anext(stream)
    assert tick.symbol == "1HZ100V"
    assert str(tick.quote) == "1.25"
    await stream.aclose()
    assert any(request.get("forget") == "sub-1" for request in fake_socket.sent)
    await adapter.close()

@pytest.mark.asyncio
async def test_deriv_provider_errors_are_normalized(fake_socket: FakeWebSocket) -> None:
    adapter = DerivMarketDataAdapter()
    with pytest.raises(BrokerAdapterError) as captured:
        await adapter._request({"unsupported_method": 1})
    assert captured.value.error.provider == "deriv"
    assert captured.value.error.code == "InvalidRequest"
    assert not captured.value.error.retryable
    await adapter.close()

@pytest.mark.asyncio
async def test_adapter_connection_status_is_explicit(fake_socket: FakeWebSocket) -> None:
    adapter = DerivMarketDataAdapter()
    status = await adapter.get_feed_status()
    assert status.state.value == "stopped"
    await adapter.connect()
    status = await adapter.get_feed_status()
    assert status.state.value == "connected"
    await adapter.close()

@pytest.mark.asyncio
async def test_connection_failure_is_normalized(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fail_connect(*args: Any, **kwargs: Any) -> Any:
        del args, kwargs
        raise OSError("network details are not exposed")

    monkeypatch.setattr(adapter_module, "connect", fail_connect)
    adapter = DerivMarketDataAdapter()
    with pytest.raises(BrokerAdapterError) as captured:
        await adapter.connect()
    assert captured.value.error.code == "CONNECTION_ERROR"
    assert captured.value.error.retryable
    assert "network details" not in captured.value.error.message

@pytest.mark.asyncio
async def test_historical_tick_arguments_are_validated(fake_socket: FakeWebSocket) -> None:
    from datetime import datetime

    adapter = DerivMarketDataAdapter()
    with pytest.raises(ValueError):
        await adapter.get_historical_ticks("1HZ100V", count=0)
    with pytest.raises(ValueError):
        await adapter.get_historical_ticks("1HZ100V", start=datetime(2026, 1, 1))
    await adapter.close()

@pytest.mark.asyncio
async def test_malformed_provider_responses_are_normalized(fake_socket: FakeWebSocket) -> None:
    adapter = DerivMarketDataAdapter()

    async def bad_symbols(payload: dict[str, Any]) -> dict[str, Any]:
        del payload
        return {"active_symbols": None}

    adapter._request = bad_symbols  # type: ignore[method-assign]
    with pytest.raises(BrokerAdapterError) as symbols_error:
        await adapter.list_active_instruments()
    assert symbols_error.value.error.code == "INVALID_PROVIDER_RESPONSE"

    async def bad_contracts(payload: dict[str, Any]) -> dict[str, Any]:
        del payload
        return {"contracts_for": {"unexpected": []}}

    adapter._request = bad_contracts  # type: ignore[method-assign]
    with pytest.raises(BrokerAdapterError):
        await adapter.get_contract_capabilities("1HZ100V")

    async def bad_history(payload: dict[str, Any]) -> dict[str, Any]:
        del payload
        return {"history": {"prices": ["1"], "times": []}}

    adapter._request = bad_history  # type: ignore[method-assign]
    with pytest.raises(BrokerAdapterError):
        await adapter.get_historical_ticks("1HZ100V")
    await adapter.close()

@pytest.mark.asyncio
async def test_subscriber_queue_overflow_fails_closed() -> None:
    import asyncio

    from app.domain.errors import BrokerAdapterError

    adapter = DerivMarketDataAdapter()
    queue: asyncio.Queue[Any] = asyncio.Queue(maxsize=1)
    queue.put_nowait(None)
    adapter._queues["1HZ100V"].add(queue)
    adapter._dispatch_message(
        {"tick": {"symbol": "1HZ100V", "quote": "1.25", "epoch": 1767225600}}
    )
    error = queue.get_nowait()
    assert isinstance(error, BrokerAdapterError)
    assert error.error.code == "SUBSCRIBER_OVERFLOW"

@pytest.mark.asyncio
async def test_request_timeout_is_normalized(fake_socket: FakeWebSocket) -> None:
    adapter = DerivMarketDataAdapter(request_timeout_seconds=0.01)

    async def no_response(raw: str) -> None:
        fake_socket.sent.append(json.loads(raw))

    fake_socket.send = no_response  # type: ignore[method-assign]
    with pytest.raises(BrokerAdapterError) as captured:
        await adapter._request({"active_symbols": "full"})
    assert captured.value.error.code == "REQUEST_TIMEOUT"
    await adapter.close()

@pytest.mark.asyncio
async def test_reader_ignores_invalid_json_and_updates_last_message(
    fake_socket: FakeWebSocket,
) -> None:
    import asyncio

    adapter = DerivMarketDataAdapter()
    await adapter.connect()
    await fake_socket.messages.put("not-json")
    await asyncio.sleep(0)
    status = await adapter.get_feed_status()
    assert status.last_message_at is not None
    await adapter.close()

@pytest.mark.asyncio
async def test_adapter_connect_is_idempotent(fake_socket: FakeWebSocket) -> None:
    adapter = DerivMarketDataAdapter()
    await asyncio.gather(adapter.connect(), adapter.connect())
    assert (await adapter.get_feed_status()).state.value == "connected"
    await adapter.close()

@pytest.mark.asyncio
async def test_subscribe_error_removes_local_queue(fake_socket: FakeWebSocket) -> None:
    adapter = DerivMarketDataAdapter()

    async def fail_request(payload: dict[str, Any]) -> dict[str, Any]:
        del payload
        raise BrokerAdapterError(
            normalize_error({"error": {"code": "InvalidSymbol", "message": "invalid"}}).error
        )

    adapter._request = fail_request  # type: ignore[method-assign]
    with pytest.raises(BrokerAdapterError):
        await anext(adapter.subscribe_ticks("BAD_SYMBOL"))
    assert not adapter._queues
    await adapter.close()

@pytest.mark.asyncio
async def test_adapter_metadata_declares_public_market_data_only() -> None:
    adapter = DerivMarketDataAdapter()
    metadata = adapter.metadata
    assert metadata.provider == "deriv"
    assert metadata.api_version == "public-options-websocket"
    assert metadata.supported_environments

@pytest.mark.asyncio
async def test_historical_response_missing_history_is_rejected(fake_socket: FakeWebSocket) -> None:
    adapter = DerivMarketDataAdapter()

    async def missing_history(payload: dict[str, Any]) -> dict[str, Any]:
        del payload
        return {"msg_type": "history"}

    adapter._request = missing_history  # type: ignore[method-assign]
    with pytest.raises(BrokerAdapterError):
        await adapter.get_historical_ticks("1HZ100V")
    await adapter.close()

@pytest.mark.asyncio
async def test_repeated_waiting_subscriber_cancellation_shields_unsubscribe(
    fake_socket: FakeWebSocket,
) -> None:
    adapter = DerivMarketDataAdapter(cleanup_timeout_seconds=0.5)
    original_send = fake_socket.send
    subscribed = asyncio.Event()

    async def omit_initial_tick(raw: str) -> None:
        request = json.loads(raw)
        if "ticks" in request:
            fake_socket.sent.append(request)
            await fake_socket.messages.put(
                json.dumps(
                    {
                        "req_id": request["req_id"],
                        "msg_type": "tick",
                        "subscription": {"id": "sub-1"},
                    }
                )
            )
            return
        await original_send(raw)

    fake_socket.send = omit_initial_tick  # type: ignore[method-assign]
    original_request = adapter._request

    async def tracked_request(payload: dict[str, Any]) -> dict[str, Any]:
        response = await original_request(payload)
        if "ticks" in payload:
            subscribed.set()
        return response

    adapter._request = tracked_request  # type: ignore[method-assign]

    async def consume() -> None:
        async for _tick in adapter.subscribe_ticks("1HZ100V"):
            pass

    for cycle in range(5):
        subscribed.clear()
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(consume)
            await asyncio.wait_for(subscribed.wait(), timeout=1)
            await asyncio.sleep(0)
            task_group.cancel_scope.cancel()

        forget_requests = [item for item in fake_socket.sent if item.get("forget") == "sub-1"]
        assert len(forget_requests) == cycle + 1
        assert not adapter._queues

    await adapter.close()

@pytest.mark.asyncio
async def test_unsubscribe_cleanup_has_a_bounded_timeout(
    fake_socket: FakeWebSocket,
) -> None:
    adapter = DerivMarketDataAdapter(cleanup_timeout_seconds=0.02)
    original_send = fake_socket.send
    subscribed = asyncio.Event()

    async def ignore_forget_and_omit_initial_tick(raw: str) -> None:
        request = json.loads(raw)
        if "forget" in request:
            fake_socket.sent.append(request)
            return
        if "ticks" in request:
            fake_socket.sent.append(request)
            await fake_socket.messages.put(
                json.dumps(
                    {
                        "req_id": request["req_id"],
                        "msg_type": "tick",
                        "subscription": {"id": "sub-1"},
                    }
                )
            )
            return
        await original_send(raw)

    fake_socket.send = ignore_forget_and_omit_initial_tick  # type: ignore[method-assign]
    original_request = adapter._request

    async def tracked_request(payload: dict[str, Any]) -> dict[str, Any]:
        response = await original_request(payload)
        if "ticks" in payload:
            subscribed.set()
        return response

    adapter._request = tracked_request  # type: ignore[method-assign]

    async def consume() -> None:
        async for _tick in adapter.subscribe_ticks("1HZ100V"):
            pass

    async def cancel_consumer() -> None:
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(consume)
            await asyncio.wait_for(subscribed.wait(), timeout=1)
            await asyncio.sleep(0)
            task_group.cancel_scope.cancel()

    await asyncio.wait_for(cancel_consumer(), timeout=1)
    assert any(item.get("forget") == "sub-1" for item in fake_socket.sent)
    assert not adapter._queues
    await adapter.close()


@pytest.mark.asyncio
async def test_deriv_adapter_correlates_application_ping_response(
    fake_socket: FakeWebSocket,
) -> None:
    adapter = DerivMarketDataAdapter()
    response = await adapter._request({"ping": 1})
    assert response["msg_type"] == "ping"
    assert any(request.get("ping") == 1 for request in fake_socket.sent)
    await adapter.close()


@pytest.mark.asyncio
async def test_adapter_close_cancels_application_heartbeat(fake_socket: FakeWebSocket) -> None:
    adapter = DerivMarketDataAdapter()
    await adapter.connect()
    heartbeat_task = adapter._heartbeat_task
    assert heartbeat_task is not None
    await adapter.close()
    assert heartbeat_task.done()
    assert heartbeat_task.cancelled()


@pytest.mark.asyncio
async def test_background_heartbeat_sends_ping_and_is_cancelled_on_close(
    fake_socket: FakeWebSocket,
) -> None:
    adapter = DerivMarketDataAdapter()
    await adapter.connect()
    adapter._heartbeat_interval = 0.001
    await asyncio.wait_for(
        _wait_for_ping(fake_socket),
        timeout=1,
    )
    heartbeat_task = adapter._heartbeat_task
    await adapter.close()
    assert heartbeat_task is not None and heartbeat_task.cancelled()


async def _wait_for_ping(fake_socket: FakeWebSocket) -> None:
    while not any(request.get("ping") == 1 for request in fake_socket.sent):
        await asyncio.sleep(0.001)


@pytest.mark.asyncio
async def test_unexpected_provider_close_fails_all_symbol_subscribers_with_diagnostics(
    fake_socket: FakeWebSocket,
    caplog: pytest.LogCaptureFixture,
) -> None:
    adapter = DerivMarketDataAdapter()
    received_errors: dict[str, Exception] = {}

    async def consume(symbol: str) -> None:
        try:
            async for _tick in adapter.subscribe_ticks(symbol):
                pass
        except Exception as exc:
            received_errors[symbol] = exc

    consumers = [
        asyncio.create_task(consume("1HZ100V")),
        asyncio.create_task(consume("1HZ10V")),
    ]
    await asyncio.wait_for(
        _wait_for_subscriptions(fake_socket, expected=2),
        timeout=1,
    )
    await fake_socket.messages.put(
        ConnectionClosedError(Close(1011, "provider restart"), None)
    )
    heartbeat_task = adapter._heartbeat_task
    await asyncio.wait_for(asyncio.gather(*consumers), timeout=1)
    await asyncio.sleep(0)

    assert heartbeat_task is not None and heartbeat_task.cancelled()
    assert adapter._heartbeat_task is None
    assert set(received_errors) == {"1HZ100V", "1HZ10V"}
    assert all(isinstance(error, BrokerAdapterError) for error in received_errors.values())
    assert not adapter._queues

    close_records = [
        record for record in caplog.records
        if record.message == "deriv_websocket_closed"
    ]
    assert len(close_records) == 1
    assert close_records[0].close_code == 1011
    assert close_records[0].close_reason == "provider restart"
    assert close_records[0].closure_mode == "exception"
    await adapter.close()


@pytest.mark.asyncio
async def test_transport_failure_logs_exception_type_and_message(
    fake_socket: FakeWebSocket,
    caplog: pytest.LogCaptureFixture,
) -> None:
    adapter = DerivMarketDataAdapter()
    consumer = asyncio.create_task(_consume_until_error(adapter, "1HZ100V"))
    await asyncio.wait_for(
        _wait_for_subscriptions(fake_socket, expected=1),
        timeout=1,
    )
    await fake_socket.messages.put(OSError("simulated network reset"))
    await asyncio.wait_for(consumer, timeout=1)

    records = [
        record for record in caplog.records
        if record.message == "deriv_websocket_transport_failed"
    ]
    assert len(records) == 1
    assert records[0].error_type == "OSError"
    assert records[0].transport_error == "simulated network reset"
    assert not adapter._queues
    await adapter.close()


async def _wait_for_subscriptions(
    fake_socket: FakeWebSocket,
    *,
    expected: int,
) -> None:
    while sum("ticks" in request for request in fake_socket.sent) < expected:
        await asyncio.sleep(0.001)


async def _consume_until_error(adapter: DerivMarketDataAdapter, symbol: str) -> None:
    with pytest.raises(BrokerAdapterError):
        async for _tick in adapter.subscribe_ticks(symbol):
            pass

@pytest.mark.asyncio
async def test_same_symbol_consumers_share_one_provider_subscription(
    fake_socket: FakeWebSocket,
) -> None:
    adapter = DerivMarketDataAdapter()
    first_ticks: asyncio.Queue[Any] = asyncio.Queue()
    second_ticks: asyncio.Queue[Any] = asyncio.Queue()

    async def consume(received: asyncio.Queue[Any]) -> None:
        async for tick in adapter.subscribe_ticks("1HZ100V"):
            received.put_nowait(tick)

    first = asyncio.create_task(consume(first_ticks))
    second = asyncio.create_task(consume(second_ticks))

    async def wait_for_local_consumers() -> None:
        while len(adapter._queues.get("1HZ100V", set())) != 2:
            await asyncio.sleep(0.001)

    await asyncio.wait_for(wait_for_local_consumers(), timeout=1)
    tick_requests = [request for request in fake_socket.sent if "ticks" in request]
    assert len(tick_requests) == 1

    await fake_socket.messages.put(
        json.dumps(
            {
                "msg_type": "tick",
                "tick": {"symbol": "1HZ100V", "quote": "1.26", "epoch": 1767225603},
            }
        )
    )
    # Consume the initial response tick before asserting fan-out of a later tick.
    await asyncio.wait_for(first_ticks.get(), timeout=1)
    await fake_socket.messages.put(
        json.dumps(
            {
                "msg_type": "tick",
                "tick": {"symbol": "1HZ100V", "quote": "1.27", "epoch": 1767225604},
            }
        )
    )
    await asyncio.wait_for(first_ticks.get(), timeout=1)
    await asyncio.wait_for(second_ticks.get(), timeout=1)

    first.cancel()
    await asyncio.gather(first, return_exceptions=True)
    assert not any(request.get("forget") == "sub-1" for request in fake_socket.sent)
    assert len(adapter._queues.get("1HZ100V", set())) == 1

    second.cancel()
    await asyncio.gather(second, return_exceptions=True)
    forget_requests = [request for request in fake_socket.sent if request.get("forget") == "sub-1"]
    assert len(forget_requests) == 1
    assert not adapter._queues
    assert not adapter._provider_subscribed
    await adapter.close()


@pytest.mark.asyncio
async def test_cancelled_subscribe_is_reconciled_before_consumer_cleanup(
    fake_socket: FakeWebSocket,
) -> None:
    adapter = DerivMarketDataAdapter(
        request_timeout_seconds=1.0,
        cleanup_timeout_seconds=0.5,
    )
    original_send = fake_socket.send
    subscribe_sent = asyncio.Event()
    subscribe_request: dict[str, Any] = {}

    async def delay_subscribe_ack(raw: str) -> None:
        request = json.loads(raw)
        if "ticks" in request:
            fake_socket.sent.append(request)
            subscribe_request.update(request)
            subscribe_sent.set()
            return
        await original_send(raw)

    fake_socket.send = delay_subscribe_ack  # type: ignore[method-assign]
    stream = adapter.subscribe_ticks("1HZ100V")
    consumer = asyncio.create_task(anext(stream))
    await asyncio.wait_for(subscribe_sent.wait(), timeout=1)

    consumer.cancel()
    await asyncio.sleep(0)
    assert not consumer.done()

    await fake_socket.messages.put(
        json.dumps(
            {
                "req_id": subscribe_request["req_id"],
                "msg_type": "tick",
                "tick": {
                    "symbol": "1HZ100V",
                    "quote": "1.25",
                    "epoch": 1767225602,
                },
                "subscription": {"id": "sub-cancel"},
            }
        )
    )

    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(consumer, timeout=1)

    assert any(item.get("forget") == "sub-cancel" for item in fake_socket.sent)
    assert "1HZ100V" not in adapter._provider_subscribed
    assert "1HZ100V" not in adapter._subscription_ids
    assert not adapter._queues
    assert (await adapter.get_feed_status()).state.value == "connected"
    await adapter.close()
