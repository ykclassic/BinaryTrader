"""Tests for read-only per-instrument market endpoints and SSE proxy."""
from collections.abc import AsyncIterator, Sequence
from datetime import datetime

from fastapi.testclient import TestClient

from app.core.config import Settings
from app.domain.models import ContractCapability, Tick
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
    from collections.abc import Sequence

    from app.domain.models import Instrument

    class BrokenDiscoveryAdapter(ContractFixtureAdapter):
        async def list_active_instruments(self) -> Sequence[Instrument]:
            raise OSError("provider discovery details")

    app = create_app(Settings(environment="test"))
    app.state.market_data_service = MarketDataService(BrokenDiscoveryAdapter())
    response = TestClient(app).get(
        "/api/v1/market/instruments/TEST_SYMBOL/contracts"
    )
    assert response.status_code == 502
    assert response.json()["detail"]["code"] == "MARKET_DATA_PROVIDER_UNAVAILABLE"
    assert "provider discovery details" not in response.text
