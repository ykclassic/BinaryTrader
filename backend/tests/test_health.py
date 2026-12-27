"""Health endpoint and middleware tests."""
from fastapi.testclient import TestClient

from pydantic import SecretStr

from app.core.config import Settings
from app.main import create_app


def client(environment: str = "test") -> TestClient:
    return TestClient(create_app(Settings(environment=environment)))


def test_liveness_returns_ok() -> None:
    response = client().get("/api/v1/health/live")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_readiness_returns_ready() -> None:
    response = client().get("/api/v1/health/ready")
    assert response.status_code == 200
    assert response.json() == {"status": "ready"}


def test_dependencies_health_distinguishes_disabled_services() -> None:
    response = client().get("/api/v1/health/dependencies")
    assert response.status_code == 200
    payload = response.json()
    assert payload["status"] == "healthy"
    assert payload["api"]["status"] == "healthy"
    assert payload["database"]["status"] == "disabled"
    assert payload["provider"]["status"] == "disabled"
    assert payload["market_data_freshness"]["status"] == "disabled"
    assert payload["ingestion_worker"]["status"] == "not_configured"
    assert payload["background_jobs"]["status"] == "not_observed"


def test_request_id_is_returned_when_valid() -> None:
    response = client().get("/api/v1/health/live", headers={"X-Request-ID": "test-run-123"})
    assert response.headers["X-Request-ID"] == "test-run-123"


def test_invalid_request_id_is_replaced() -> None:
    response = client().get("/api/v1/health/live", headers={"X-Request-ID": "bad value!"})
    assert response.headers["X-Request-ID"] != "bad value!"
    assert len(response.headers["X-Request-ID"]) == 36


def test_production_hides_openapi_docs() -> None:
    assert client("production").get("/docs").status_code == 404


def test_unknown_route_returns_not_found() -> None:
    assert client().get("/api/v1/not-a-route").status_code == 404


def test_dependencies_health_reports_missing_required_services_as_degraded() -> None:
    settings = Settings(
        market_data_enabled=True,
        market_persistence_enabled=True,
        market_watch_symbols=("1HZ100V",),
        database_url=SecretStr(
            "postgresql://app:secret@db.example/db?sslmode=require"
        ),
    )
    response = TestClient(create_app(settings)).get("/api/v1/health/dependencies")

    assert response.status_code == 200
    payload = response.json()
    assert payload["status"] == "degraded"
    assert payload["database"]["status"] == "degraded"
    assert payload["provider"]["status"] == "degraded"
    assert payload["market_data_freshness"]["status"] == "degraded"
    assert payload["ingestion_worker"]["status"] == "degraded"
