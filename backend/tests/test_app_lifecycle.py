"""Application lifespan and middleware integration tests."""
from fastapi.testclient import TestClient

from app.core.config import Settings
from app.main import create_app
from tests.fixtures.adapter_contract import ContractFixtureAdapter


def test_enabled_market_data_starts_and_closes_service(monkeypatch) -> None:
    import app.main as main_module

    monkeypatch.setattr(
        main_module, "DerivMarketDataAdapter", lambda websocket_url: ContractFixtureAdapter()
    )
    app = create_app(Settings(environment="test", market_data_enabled=True))
    with TestClient(app) as client:
        assert client.get("/api/v1/market/instruments").status_code == 200
        assert app.state.market_data_service is not None
    assert app.state.market_data_service is None


def test_startup_provider_failure_keeps_api_alive_and_marks_degraded(monkeypatch) -> None:
    import app.main as main_module

    class UnavailableAdapter(ContractFixtureAdapter):
        async def connect(self) -> None:
            raise OSError("provider offline")

    monkeypatch.setattr(
        main_module, "DerivMarketDataAdapter", lambda websocket_url: UnavailableAdapter()
    )
    app = create_app(Settings(environment="test", market_data_enabled=True))
    with TestClient(app) as client:
        response = client.get("/api/v1/market/feed-status")
        assert response.status_code == 200
        assert response.json()["state"] == "degraded"


def test_cors_preflight_is_limited_to_configured_origins() -> None:
    app = create_app(
        Settings(environment="test", allowed_origins=("https://example.test",))
    )
    response = TestClient(app).options(
        "/api/v1/health/live",
        headers={
            "Origin": "https://example.test",
            "Access-Control-Request-Method": "GET",
        },
    )
    assert response.status_code == 200
    assert response.headers["access-control-allow-origin"] == "https://example.test"


def test_invalid_query_returns_normalized_validation_error() -> None:
    app = create_app(Settings(environment="test"))
    response = TestClient(app).get("/api/v1/market/instruments?refresh=not-a-bool")
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "VALIDATION_ERROR"


def test_unhandled_route_exception_returns_generic_error() -> None:
    app = create_app(Settings(environment="test"))

    async def explode() -> None:
        raise RuntimeError("do not expose this internal message")

    app.add_api_route("/test-exception", explode, methods=["GET"])
    response = TestClient(app, raise_server_exceptions=False).get("/test-exception")
    assert response.status_code == 500
    assert "do not expose" not in response.text
