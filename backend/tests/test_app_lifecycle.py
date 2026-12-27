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


def test_enabled_persistence_initializes_and_closes_repository(monkeypatch) -> None:
    from pydantic import SecretStr

    import app.main as main_module

    class FakeRepository:
        def __init__(self) -> None:
            self.connected = False
            self.closed = False
            self.instruments = ()

        async def connect(self) -> None:
            self.connected = True

        async def close(self) -> None:
            self.closed = True

        async def upsert_instruments(self, instruments) -> None:
            self.instruments = instruments

        async def persist_tick(self, tick) -> bool:
            return True

    repository = FakeRepository()
    monkeypatch.setattr(
        main_module,
        "PostgresMarketDataRepository",
        lambda database_url, min_pool_size, max_pool_size: repository,
    )
    monkeypatch.setattr(
        main_module, "DerivMarketDataAdapter", lambda websocket_url: ContractFixtureAdapter()
    )
    app = create_app(
        Settings(
            environment="test",
            market_data_enabled=True,
            market_persistence_enabled=True,
            database_url=SecretStr(
                "postgresql://app:secret@db.example/db?sslmode=require"
            ),
            market_watch_symbols=("TEST_SYMBOL",),
        )
    )

    with TestClient(app):
        assert repository.connected is True
        assert app.state.market_data_repository is repository
        assert repository.instruments[0].symbol == "TEST_SYMBOL"

    assert repository.closed is True
    assert app.state.market_data_repository is None

def test_json_formatter_includes_safe_diagnostics_and_excludes_unknown_fields() -> None:
    import json
    import logging

    from app.core.logging import JsonFormatter

    record = logging.LogRecord(
        "binarytrader.test",
        logging.WARNING,
        __file__,
        1,
        "diagnostic_event",
        (),
        None,
    )
    record.symbol = "1HZ100V"
    record.failure_kind = "timeout"
    record.provider_code = "REQUEST_TIMEOUT"
    record.api_token = "must-not-be-logged"

    payload = json.loads(JsonFormatter().format(record))
    assert payload["symbol"] == "1HZ100V"
    assert payload["failure_kind"] == "timeout"
    assert payload["provider_code"] == "REQUEST_TIMEOUT"
    assert "api_token" not in payload
