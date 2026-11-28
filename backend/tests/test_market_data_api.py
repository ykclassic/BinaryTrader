"""Read-only market-data API tests using a deterministic adapter fixture."""
from fastapi.testclient import TestClient

from app.core.config import Settings
from app.main import create_app
from app.services.market_data import MarketDataService
from tests.fixtures.adapter_contract import ContractFixtureAdapter


def test_market_data_disabled_returns_503() -> None:
    client = TestClient(create_app(Settings(environment="test")))
    response = client.get("/api/v1/market/instruments")
    assert response.status_code == 503
    assert response.json()["detail"]["code"] == "MARKET_DATA_DISABLED"


def test_instruments_endpoint_returns_normalized_records() -> None:
    app = create_app(Settings(environment="test"))
    app.state.market_data_service = MarketDataService(ContractFixtureAdapter())
    response = TestClient(app).get("/api/v1/market/instruments")
    assert response.status_code == 200
    assert response.json()[0]["symbol"] == "TEST_SYMBOL"


def test_feed_status_endpoint_returns_normalized_status() -> None:
    app = create_app(Settings(environment="test"))
    app.state.market_data_service = MarketDataService(ContractFixtureAdapter())
    response = TestClient(app).get("/api/v1/market/feed-status")
    assert response.status_code == 200
    assert response.json()["provider"] == "fixture"



def test_instrument_provider_failure_returns_generic_502() -> None:
    from collections.abc import Sequence

    from app.domain.models import Instrument
    from tests.fixtures.adapter_contract import ContractFixtureAdapter

    class UnavailableAdapter(ContractFixtureAdapter):
        async def list_active_instruments(self) -> Sequence[Instrument]:
            raise OSError("provider credentials or network details")

    app = create_app(Settings(environment="test"))
    app.state.market_data_service = MarketDataService(UnavailableAdapter())
    response = TestClient(app).get("/api/v1/market/instruments?refresh=true")
    assert response.status_code == 502
    assert response.json()["detail"]["code"] == "MARKET_DATA_PROVIDER_UNAVAILABLE"
    assert "provider credentials" not in response.text
