"""Tests for read-only per-instrument market endpoints and SSE proxy."""
import asyncio
from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from fastapi.testclient import TestClient

from app.core.config import Settings
from app.domain.models import ContractCapability, FeedState, Tick
from app.main import create_app
from app.services.market_data import MarketDataService
from tests.fixtures.adapter_contract import ContractFixtureAdapter


def make_client() -> TestClient:
    app = create_app(Settings(environment="test"))
    app.state.market_data_service = MarketDataService(ContractFixtureAdapter())
    return TestClient(app)


def test_contract_capabilities_are_scoped_to_discovered_symbol() -> None:
    response = make_client().get("/api/v1/market/instruments/TEST_SYMBOL/contracts")
    assert response.status_code == 200
    assert response.json() == []


def test_contract_capabilities_reject_unknown_symbol() -> None:
    response = make_client().get("/api/v1/market/instruments/UNKNOWN/contracts")
    assert response.status_code == 404


def test_history_is_bounded_and_symbol_scoped() -> None:
    response = make_client().get("/api/v1/market/instruments/TEST_SYMBOL/history?count=100")
    assert response.status_code == 200
    assert response.json() == []


def test_history_rejects_count_outside_bounds() -> None:
    response = make_client().get("/api/v1/market/instruments/TEST_SYMBOL/history?count=5001")
    assert response.status_code == 422

def test_sse_stream_proxies_normalized_tick_and_is_read_only() -> None:
    response = make_client().get("/api/v1/market/instruments/TEST_SYMBOL/stream")
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")
    assert "event: tick" in response.text
    assert '"symbol":"TEST_SYMBOL"' in response.text

def test_sse_does_not_emit_ticks_with_regressive_provider_timestamps() -> None:
    class RegressiveAdapter(ContractFixtureAdapter):
        def subscribe_ticks(self, symbol: str) -> AsyncIterator[Tick]:
            async def stream() -> AsyncIterator[Tick]:
                base = datetime(2026, 1, 1, tzinfo=UTC)
                yield Tick(
                    provider="fixture",
                    symbol=symbol,
                    quote=Decimal("2.00"),
                    provider_timestamp=base + timedelta(seconds=2),
                    received_at=base + timedelta(seconds=2),
                )
                yield Tick(
                    provider="fixture",
                    symbol=symbol,
                    quote=Decimal("1.00"),
                    provider_timestamp=base + timedelta(seconds=1),
                    received_at=base + timedelta(seconds=3),
                )

            return stream()

    app = create_app(Settings(environment="test"))
    service = MarketDataService(RegressiveAdapter())
    app.state.market_data_service = service

    response = TestClient(app).get("/api/v1/market/instruments/TEST_SYMBOL/stream")

    assert response.status_code == 200
    assert response.text.count("event: tick") == 1
    assert '"quote":"2.00"' in response.text
    assert '"quote":"1.00"' not in response.text
    assert service.monitor.last_provider_timestamp["TEST_SYMBOL"] == datetime(
        2026, 1, 1, 0, 0, 2, tzinfo=UTC
    )

def test_sse_valid_tick_recovers_monitor_state_after_degradation() -> None:
    app = create_app(Settings(environment="test"))

    class DegradingAdapter(ContractFixtureAdapter):
        def subscribe_ticks(self, symbol: str) -> AsyncIterator[Tick]:
            async def stream() -> AsyncIterator[Tick]:
                app.state.market_data_service.monitor.mark_degraded()
                async for tick in super(DegradingAdapter, self).subscribe_ticks(symbol):
                    yield tick

            return stream()

    service = MarketDataService(DegradingAdapter())
    app.state.market_data_service = service

    response = TestClient(app).get("/api/v1/market/instruments/TEST_SYMBOL/stream")

    assert response.status_code == 200
    assert "event: tick" in response.text
    assert service.monitor.snapshot().state == FeedState.SUBSCRIBED


def test_capability_provider_failure_is_normalized() -> None:
    class BrokenAdapter(ContractFixtureAdapter):
        async def get_contract_capabilities(
            self, symbol: str
        ) -> Sequence[ContractCapability]:
            del symbol
            raise OSError("provider internal details")

    app = create_app(Settings(environment="test"))
    app.state.market_data_service = MarketDataService(BrokenAdapter())
    response = TestClient(app).get("/api/v1/market/instruments/TEST_SYMBOL/contracts")
    assert response.status_code == 502
    assert response.json()["detail"]["code"] == "CAPABILITY_DISCOVERY_UNAVAILABLE"
    assert "provider internal details" not in response.text


def test_history_provider_failure_is_normalized() -> None:
    class BrokenAdapter(ContractFixtureAdapter):
        async def get_historical_ticks(
            self, symbol: str, *, start: datetime | None = None, count: int = 100
        ) -> Sequence[Tick]:
            del symbol, start, count
            raise OSError("provider internal details")

    app = create_app(Settings(environment="test"))
    app.state.market_data_service = MarketDataService(BrokenAdapter())
    response = TestClient(app).get("/api/v1/market/instruments/TEST_SYMBOL/history")
    assert response.status_code == 502
    assert response.json()["detail"]["code"] == "HISTORICAL_DATA_UNAVAILABLE"
    assert "provider internal details" not in response.text

def test_sse_provider_failure_is_sanitized() -> None:
    class BrokenAdapter(ContractFixtureAdapter):
        def subscribe_ticks(self, symbol: str) -> AsyncIterator[Tick]:
            del symbol

            async def stream() -> AsyncIterator[Tick]:
                raise OSError("private provider payload")
                yield  # pragma: no cover

            return stream()

    app = create_app(Settings(environment="test"))
    app.state.market_data_service = MarketDataService(BrokenAdapter())
    response = TestClient(app).get("/api/v1/market/instruments/TEST_SYMBOL/stream")
    assert response.status_code == 200
    assert "LIVE_FEED_UNAVAILABLE" in response.text
    assert "private provider payload" not in response.text


def test_instrument_discovery_failure_blocks_symbol_specific_endpoints() -> None:
    class BrokenDiscoveryAdapter(ContractFixtureAdapter):
        async def list_active_instruments(self):
            raise OSError("provider discovery details")

    app = create_app(Settings(environment="test"))
    app.state.market_data_service = MarketDataService(BrokenDiscoveryAdapter())
    response = TestClient(app).get(
        "/api/v1/market/instruments/TEST_SYMBOL/contracts"
    )
    assert response.status_code == 502
    assert response.json()["detail"]["code"] == "MARKET_DATA_PROVIDER_UNAVAILABLE"
    assert "provider discovery details" not in response.text


def test_history_normalizes_instrument_discovery_failure() -> None:
    class BrokenDiscoveryAdapter(ContractFixtureAdapter):
        async def list_active_instruments(self):
            raise OSError("private discovery details")

    app = create_app(Settings(environment="test"))
    app.state.market_data_service = MarketDataService(BrokenDiscoveryAdapter())

    response = TestClient(app).get(
        "/api/v1/market/instruments/TEST_SYMBOL/history"
    )

    assert response.status_code == 502
    assert response.json()["detail"]["code"] == "MARKET_DATA_PROVIDER_UNAVAILABLE"
    assert "private discovery details" not in response.text

def test_sse_normalizes_instrument_discovery_failure_before_streaming() -> None:
    class BrokenDiscoveryAdapter(ContractFixtureAdapter):
        async def list_active_instruments(self):
            raise OSError("private discovery details")

    app = create_app(Settings(environment="test"))
    app.state.market_data_service = MarketDataService(BrokenDiscoveryAdapter())

    response = TestClient(app).get(
        "/api/v1/market/instruments/TEST_SYMBOL/stream"
    )

    assert response.status_code == 502
    assert response.json()["detail"]["code"] == "MARKET_DATA_PROVIDER_UNAVAILABLE"
    assert "private discovery details" not in response.text

def test_sse_connection_limit_rejects_excess_concurrent_streams_and_releases_slot(
) -> None:
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    from app.api.market_data import SSEConnectionLimiter

    entered_stream = Event()
    release_stream = Event()

    class BlockingAdapter(ContractFixtureAdapter):
        def subscribe_ticks(self, symbol: str) -> AsyncIterator[Tick]:
            async def stream() -> AsyncIterator[Tick]:
                entered_stream.set()
                # Event-based synchronization makes the overlap deterministic.
                assert release_stream.wait(timeout=2), "test did not release the first stream"
                async for tick in super(BlockingAdapter, self).subscribe_ticks(symbol):
                    yield tick

            return stream()

    app = create_app(Settings(environment="test"))
    app.state.market_data_service = MarketDataService(BlockingAdapter())
    app.state.sse_connection_limiter = SSEConnectionLimiter(limit=1)
    client = TestClient(app)
    stream_url = "/api/v1/market/instruments/TEST_SYMBOL/stream"

    def hold_first_stream() -> tuple[int, str]:
        with client.stream("GET", stream_url) as response:
            body = "".join(response.iter_text())
            return response.status_code, body

    with ThreadPoolExecutor(max_workers=1) as executor:
        first = executor.submit(hold_first_stream)
        assert entered_stream.wait(timeout=2), "first SSE stream did not start"

        rejected = client.get(stream_url)
        assert rejected.status_code == 429
        assert rejected.json()["detail"]["code"] == "SSE_CONNECTION_LIMIT_REACHED"
        assert rejected.headers["retry-after"] == "5"
        assert app.state.sse_connection_limiter.active == 1

        release_stream.set()
        first_status, first_body = first.result(timeout=2)

    assert first_status == 200
    assert "event: tick" in first_body
    assert app.state.sse_connection_limiter.active == 0

    # A released slot is reusable; this also catches leaked permits on completion.
    retry = client.get(stream_url)
    assert retry.status_code == 200
    assert app.state.sse_connection_limiter.active == 0

def test_sse_limiter_isolates_clients_and_releases_both_quotas() -> None:
    from app.api.market_data import SSEConnectionLimiter

    limiter = SSEConnectionLimiter(limit=3, per_client_limit=2)
    assert limiter.try_acquire("client-a")
    assert limiter.try_acquire("client-a")
    assert not limiter.try_acquire("client-a")
    assert limiter.try_acquire("client-b")
    assert limiter.active == 3
    assert limiter.active_for("client-a") == 2
    assert limiter.active_for("client-b") == 1
    assert not limiter.try_acquire("client-c")

    limiter.release("client-a")
    assert limiter.active == 2
    assert limiter.active_for("client-a") == 1
    assert limiter.try_acquire("client-c")
    limiter.release("client-a")
    limiter.release("client-b")
    limiter.release("client-c")
    assert limiter.active == 0
    assert limiter.active_for("client-a") == 0
    assert limiter.active_for("client-b") == 0
    assert limiter.active_for("client-c") == 0

def test_sse_client_identity_ignores_untrusted_forwarded_headers() -> None:
    from starlette.requests import Request

    from app.api.market_data import _client_identity

    app = create_app(Settings(environment="test"))
    request = Request(
        {
            "type": "http",
            "headers": [(b"x-forwarded-for", b"203.0.113.9")],
            "client": ("198.51.100.10", 1234),
            "app": app,
        }
    )
    assert _client_identity(request) == "198.51.100.10"

def test_sse_client_identity_uses_forwarded_chain_only_from_trusted_proxy() -> None:
    from starlette.requests import Request

    from app.api.market_data import _client_identity

    app = create_app(
        Settings(environment="test", trusted_proxy_hosts=("198.51.100.0/24",))
    )
    request = Request(
        {
            "type": "http",
            "headers": [
                (b"x-forwarded-for", b"203.0.113.9, 198.51.100.11")
            ],
            "client": ("198.51.100.10", 1234),
            "app": app,
        }
    )
    assert _client_identity(request) == "203.0.113.9"

@pytest.mark.asyncio
async def test_sse_releases_global_and_client_permits_after_client_disconnect() -> None:
    from app.api.market_data import SSEConnectionLimiter

    closed = asyncio.Event()
    released = asyncio.Event()

    class DisconnectAdapter(ContractFixtureAdapter):
        def subscribe_ticks(self, symbol: str) -> AsyncIterator[Tick]:
            async def stream() -> AsyncIterator[Tick]:
                try:
                    for index in range(5):
                        now = datetime(2026, 1, 1, tzinfo=UTC) + timedelta(seconds=index)
                        yield Tick(
                            provider="fixture",
                            symbol=symbol,
                            quote=Decimal("1.25"),
                            provider_timestamp=now,
                            received_at=now,
                        )
                    await asyncio.Event().wait()
                finally:
                    closed.set()

            return stream()

    class TrackingLimiter(SSEConnectionLimiter):
        def release(self, client_id: str = "__default__") -> None:
            super().release(client_id)
            released.set()

    app = create_app(Settings(environment="test"))
    app.state.market_data_service = MarketDataService(DisconnectAdapter())
    app.state.sse_connection_limiter = TrackingLimiter(
        limit=20, per_client_limit=1
    )
    limiter = app.state.sse_connection_limiter
    path = "/api/v1/market/instruments/TEST_SYMBOL/stream"
    first_chunk = asyncio.Event()
    disconnect = asyncio.Event()
    request_sent = False

    async def receive(disconnect_event: asyncio.Event = disconnect) -> dict[str, object]:
        nonlocal request_sent
        if not request_sent:
            request_sent = True
            return {"type": "http.request", "body": b"", "more_body": False}
        await disconnect_event.wait()
        return {"type": "http.disconnect"}

    async def send(
        message: dict[str, object], first_chunk_event: asyncio.Event = first_chunk
    ) -> None:
        if message.get("type") == "http.response.body" and message.get("body"):
            first_chunk_event.set()

    scope: dict[str, object] = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "query_string": b"",
        "root_path": "",
        "headers": [(b"accept", b"text/event-stream")],
        "client": ("192.0.2.55", 12345),
        "server": ("testserver", 80),
        "state": {},
    }

    task = asyncio.create_task(app(scope, receive, send))
    await asyncio.wait_for(first_chunk.wait(), timeout=2)
    assert limiter.active == 1
    assert limiter.active_for("192.0.2.55") == 1
    disconnect.set()
    await asyncio.wait_for(task, timeout=2)
    assert closed.is_set(), "upstream iterator was not closed"
    assert released.is_set(), "SSE permits were not released"
    assert limiter.active == 0
    assert limiter.active_for("192.0.2.55") == 0


def test_sse_client_identity_rejects_malformed_forwarded_chain() -> None:
    from fastapi import HTTPException
    from starlette.requests import Request

    from app.api.market_data import _client_identity

    app = create_app(
        Settings(environment="test", trusted_proxy_hosts=("198.51.100.0/24",))
    )
    request = Request(
        {
            "type": "http",
            "headers": [(b"x-forwarded-for", b"203.0.113.9, not-an-ip")],
            "client": ("198.51.100.10", 1234),
            "app": app,
        }
    )

    with pytest.raises(HTTPException) as captured:
        _client_identity(request)

    assert captured.value.status_code == 400
    assert captured.value.detail == {"code": "INVALID_FORWARDED_CLIENT_CHAIN"}


def test_sse_client_identity_rejects_oversized_forwarded_chain() -> None:
    from fastapi import HTTPException
    from starlette.requests import Request

    from app.api.market_data import _client_identity

    app = create_app(
        Settings(environment="test", trusted_proxy_hosts=("198.51.100.0/24",))
    )
    forwarded = ", ".join(f"203.0.113.{index % 255}" for index in range(17))
    request = Request(
        {
            "type": "http",
            "headers": [(b"x-forwarded-for", forwarded.encode())],
            "client": ("198.51.100.10", 1234),
            "app": app,
        }
    )

    with pytest.raises(HTTPException) as captured:
        _client_identity(request)

    assert captured.value.status_code == 400
    assert captured.value.detail == {"code": "INVALID_FORWARDED_CLIENT_CHAIN"}


@pytest.mark.asyncio
async def test_sse_route_rejects_malformed_forwarded_chain_before_acquiring_quota() -> None:
    import httpx

    from app.api.market_data import SSEConnectionLimiter

    app = create_app(
        Settings(
            environment="test",
            trusted_proxy_hosts=("198.51.100.0/24",),
        )
    )
    app.state.market_data_service = MarketDataService(ContractFixtureAdapter())
    limiter = SSEConnectionLimiter(limit=20, per_client_limit=3)
    app.state.sse_connection_limiter = limiter
    transport = httpx.ASGITransport(
        app=app,
        client=("198.51.100.10", 1234),
    )

    async with httpx.AsyncClient(
        transport=transport,
        base_url="http://testserver",
    ) as client:
        response = await client.get(
            "/api/v1/market/instruments/TEST_SYMBOL/stream",
            headers={"X-Forwarded-For": "203.0.113.9, invalid"},
        )

    assert response.status_code == 400
    assert response.json()["detail"]["code"] == "INVALID_FORWARDED_CLIENT_CHAIN"
    assert limiter.active == 0


@pytest.mark.asyncio
async def test_sse_releases_permits_when_asgi_send_fails_on_disconnect() -> None:
    from app.api.market_data import SSEConnectionLimiter

    closed = asyncio.Event()

    class DisconnectAdapter(ContractFixtureAdapter):
        def subscribe_ticks(self, symbol: str) -> AsyncIterator[Tick]:
            async def stream() -> AsyncIterator[Tick]:
                try:
                    now = datetime(2026, 1, 1, tzinfo=UTC)
                    yield Tick(
                        provider="fixture",
                        symbol=symbol,
                        quote=Decimal("1.25"),
                        provider_timestamp=now,
                        received_at=now,
                    )
                    await asyncio.Event().wait()
                finally:
                    closed.set()

            return stream()

    class TrackingLimiter(SSEConnectionLimiter):
        def __init__(self) -> None:
            super().__init__(limit=20, per_client_limit=1)
            self.release_calls = 0

        def release(self, client_id: str = "__default__") -> None:
            self.release_calls += 1
            super().release(client_id)

    app = create_app(Settings(environment="test"))
    app.state.market_data_service = MarketDataService(DisconnectAdapter())
    limiter = TrackingLimiter()
    app.state.sse_connection_limiter = limiter
    path = "/api/v1/market/instruments/TEST_SYMBOL/stream"
    request_sent = False

    async def receive() -> dict[str, object]:
        nonlocal request_sent
        if not request_sent:
            request_sent = True
            return {"type": "http.request", "body": b"", "more_body": False}
        await asyncio.Event().wait()
        return {"type": "http.disconnect"}

    async def send(message: dict[str, object]) -> None:
        if message.get("type") == "http.response.body" and message.get("body"):
            raise OSError("simulated ASGI client disconnect")

    scope: dict[str, object] = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.4"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "query_string": b"",
        "root_path": "",
        "headers": [(b"accept", b"text/event-stream")],
        "client": ("192.0.2.56", 12345),
        "server": ("testserver", 80),
        "state": {},
    }

    with pytest.raises(ExceptionGroup) as captured:
        await asyncio.wait_for(app(scope, receive, send), timeout=2)

    assert any(
        isinstance(error, OSError)
        for error in captured.value.exceptions
    ), "ASGI send failure was not propagated"
    assert closed.is_set(), "upstream iterator was not closed after send failure"
    assert limiter.release_calls == 1, "SSE permit must be released exactly once"
    assert limiter.active == 0
    assert limiter.active_for("192.0.2.56") == 0
