"""Tests for read-only per-instrument market endpoints and SSE proxy."""
from fastapi.testclient import TestClient

from app.core.config import Settings
from app.main import create_app
from app.services.market_data import MarketDataService
from tests.fixtures.adapter_contract import ContractFixtureAdapter


def make_client() -> TestClient:
    app = create_app(Settings(environment="test"))
    app.state.market_data_service = MarketDataService(ContractFixtureAdapter())
    return TestClient(app)


def test_contract_capabilities_are_scoped_to_discovered_symbol() -> None:
    client = make_client()
    response = client.get("/api/v1/market/instruments/TEST_SYMBOL/contracts")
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
