"""Focused tests for Deriv unsubscribe cleanup diagnostics and cancellation."""
import asyncio

import pytest

from app.brokers.deriv.adapter import DerivMarketDataAdapter
from app.domain.errors import BrokerAdapterError
from app.domain.models import BrokerError


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("error", "expected_kind", "expected_code"),
    [
        (
            BrokerAdapterError(
                BrokerError(
                    provider="deriv",
                    code="REQUEST_TIMEOUT",
                    message="provider did not respond",
                    retryable=True,
                )
            ),
            "timeout",
            "REQUEST_TIMEOUT",
        ),
        (
            BrokerAdapterError(
                BrokerError(
                    provider="deriv",
                    code="CONNECTION_ERROR",
                    message="socket closed",
                    retryable=True,
                )
            ),
            "socket_or_transport_failure",
            "CONNECTION_ERROR",
        ),
        (
            BrokerAdapterError(
                BrokerError(
                    provider="deriv",
                    code="InvalidSubscription",
                    message="unknown subscription",
                    retryable=False,
                )
            ),
            "provider_rejection",
            "InvalidSubscription",
        ),
    ],
)
async def test_unsubscribe_failure_is_classified_and_does_not_escape(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    error: BrokerAdapterError,
    expected_kind: str,
    expected_code: str,
) -> None:
    adapter = DerivMarketDataAdapter()
    subscribed = asyncio.Event()
    reader_stop = asyncio.Event()
    adapter._socket = object()  # type: ignore[assignment]
    adapter._reader_task = asyncio.create_task(reader_stop.wait())
    requests: list[dict[str, object]] = []

    async def request(payload: dict[str, object]) -> dict[str, object]:
        requests.append(payload)
        if "ticks" in payload:
            subscribed.set()
            return {"subscription": {"id": "sub-test"}}
        if "forget" in payload:
            raise error
        return {}

    monkeypatch.setattr(adapter, "_request", request)
    stream = adapter.subscribe_ticks("1HZ100V")
    next_tick = asyncio.create_task(anext(stream))
    await asyncio.wait_for(subscribed.wait(), timeout=1)
    adapter._queues["1HZ100V"].pop() if False else None
    queue = next(iter(adapter._queues["1HZ100V"]))
    await queue.put(None)
    with pytest.raises(StopAsyncIteration):
        await asyncio.wait_for(next_tick, timeout=1)

    records = [
        record for record in caplog.records
        if record.message == "deriv_subscription_cleanup_failed"
    ]
    assert len(records) == 1
    assert records[0].failure_kind == expected_kind
    assert records[0].provider_code == expected_code
    assert records[0].symbol == "1HZ100V"
    assert records[0].subscription_id == "sub-test"
    assert any("forget" in request for request in requests)

    reader_stop.set()
    await adapter._reader_task


@pytest.mark.asyncio
async def test_unsubscribe_timeout_is_observable_and_non_fatal(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    adapter = DerivMarketDataAdapter()
    subscribed = asyncio.Event()
    reader_stop = asyncio.Event()
    adapter._socket = object()  # type: ignore[assignment]
    adapter._reader_task = asyncio.create_task(reader_stop.wait())

    async def request(payload: dict[str, object]) -> dict[str, object]:
        if "ticks" in payload:
            subscribed.set()
            return {"subscription": {"id": "sub-timeout"}}
        if "forget" in payload:
            raise TimeoutError("simulated timeout")
        return {}

    monkeypatch.setattr(adapter, "_request", request)
    stream = adapter.subscribe_ticks("1HZ100V")
    next_tick = asyncio.create_task(anext(stream))
    await asyncio.wait_for(subscribed.wait(), timeout=1)
    queue = next(iter(adapter._queues["1HZ100V"]))
    await queue.put(None)
    with pytest.raises(StopAsyncIteration):
        await asyncio.wait_for(next_tick, timeout=1)

    record = next(
        record for record in caplog.records
        if record.message == "deriv_subscription_cleanup_failed"
    )
    assert record.failure_kind == "timeout"
    assert record.error_type == "TimeoutError"
    assert record.provider_code is None

    reader_stop.set()
    await adapter._reader_task


@pytest.mark.asyncio
async def test_direct_asyncio_cancellation_still_attempts_unsubscribe(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter = DerivMarketDataAdapter()
    subscribed = asyncio.Event()
    reader_stop = asyncio.Event()
    adapter._socket = object()  # type: ignore[assignment]
    adapter._reader_task = asyncio.create_task(reader_stop.wait())
    forget_called = asyncio.Event()

    async def request(payload: dict[str, object]) -> dict[str, object]:
        if "ticks" in payload:
            subscribed.set()
            return {"subscription": {"id": "sub-cancel"}}
        if "forget" in payload:
            forget_called.set()
            return {"forget": 1}
        return {}

    monkeypatch.setattr(adapter, "_request", request)

    async def consume() -> None:
        async for _tick in adapter.subscribe_ticks("1HZ100V"):
            pass

    consumer = asyncio.create_task(consume())
    await asyncio.wait_for(subscribed.wait(), timeout=1)
    consumer.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(consumer, timeout=1)
    await asyncio.wait_for(forget_called.wait(), timeout=1)
    assert not adapter._queues

    reader_stop.set()
    await adapter._reader_task
