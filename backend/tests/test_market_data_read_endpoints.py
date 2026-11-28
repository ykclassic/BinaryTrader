"""Tests for read-only per-instrument market endpoints and SSE proxy."""
from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal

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
