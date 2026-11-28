"""Deriv adapter tests with a deterministic in-memory WebSocket server."""
import asyncio
import json
from collections.abc import AsyncIterator
from typing import Any

import pytest

from app.brokers.deriv import adapter as adapter_module
from app.brokers.deriv.adapter import DerivMarketDataAdapter
from app.domain.errors import BrokerAdapterError


class FakeWebSocket:
    def __init__(self) -> None:
        self.messages: asyncio.Queue[str | None] = asyncio.Queue()
        self.sent: list[dict[str, Any]] = []

    def __aiter__(self) -> AsyncIterator[str]:
        return self._iterate()

    async def _iterate(self) -> AsyncIterator[str]:
        while True:
            item = await self.messages.get()
            if item is None:
                return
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
                        "symbol": "1HZ100V",
                        "display_name": "Volatility 100 Index",
                        "market_display_name": "Derived",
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
