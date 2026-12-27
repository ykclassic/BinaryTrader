"""Process and dependency health endpoints."""
from datetime import UTC, datetime
from typing import Literal

from fastapi import APIRouter, Request
from pydantic import BaseModel

from app.domain.models import FeedState

router = APIRouter(prefix="/health", tags=["health"])

HealthState = Literal[
    "healthy",
    "degraded",
    "disabled",
    "not_configured",
    "not_observed",
]


class HealthResponse(BaseModel):
    status: str


class DependencyHealth(BaseModel):
    status: HealthState
    detail: str | None = None
    state: str | None = None
    last_success_at: datetime | None = None
    reconnect_count: int | None = None
    active_subscriptions: int | None = None


class DependencyHealthResponse(BaseModel):
    checked_at: datetime
    status: Literal["healthy", "degraded"]
    api: DependencyHealth
    database: DependencyHealth
    provider: DependencyHealth
    market_data_freshness: DependencyHealth
    ingestion_worker: DependencyHealth
    background_jobs: DependencyHealth


@router.get("/live", response_model=HealthResponse, summary="Process liveness")
async def live() -> HealthResponse:
    """Report that the API process is alive; performs no dependency checks."""
    return HealthResponse(status="ok")


@router.get("/ready", response_model=HealthResponse, summary="Process readiness")
async def ready() -> HealthResponse:
    """Report that the API process can serve requests.

    Dependency health is reported separately by /health/dependencies.
    """
    return HealthResponse(status="ready")


@router.get(
    "/dependencies",
    response_model=DependencyHealthResponse,
    summary="Dependency and ingestion health",
)
async def dependencies(request: Request) -> DependencyHealthResponse:
    """Report API, database, provider, freshness and worker state without secrets."""
    settings = request.app.state.settings
    repository = getattr(request.app.state, "market_data_repository", None)
    service = getattr(request.app.state, "market_data_service", None)

    database = DependencyHealth(status="disabled")
    if settings.market_persistence_enabled:
        database = DependencyHealth(
            status="degraded",
            detail="Database repository is not initialized.",
        )
        if repository is not None:
            try:
                healthy = await repository.health_check()
            except Exception:
                healthy = False
            database = DependencyHealth(
                status="healthy" if healthy else "degraded",
                detail=None if healthy else "Database health check failed.",
            )

    provider = DependencyHealth(status="disabled")
    freshness = DependencyHealth(status="disabled")
    worker = DependencyHealth(status="not_configured")
    if settings.market_data_enabled:
        provider = DependencyHealth(
            status="degraded",
            detail="Market-data service is not initialized.",
        )
        freshness = DependencyHealth(
            status=(
                "degraded"
                if settings.market_watch_symbols
                else "not_configured"
            ),
            detail=(
                "Market-data service is not initialized."
                if settings.market_watch_symbols
                else "No ingestion symbols are configured."
            ),
        )
        if settings.market_watch_symbols and service is None:
            worker = DependencyHealth(
                status="degraded",
                detail="Market-data service is not initialized.",
            )
        if service is not None:
            try:
                feed = await service.get_feed_status()
            except Exception:
                provider = DependencyHealth(
                    status="degraded",
                    detail="Provider health check failed.",
                )
            else:
                connected = feed.state in {FeedState.CONNECTED, FeedState.SUBSCRIBED}
                provider = DependencyHealth(
                    status="healthy" if connected else "degraded",
                    detail=None if connected else "Provider is not connected.",
                    state=feed.state.value,
                    reconnect_count=feed.reconnect_count,
                    active_subscriptions=feed.active_subscriptions,
                    last_success_at=feed.last_message_at,
                )

                if settings.market_watch_symbols:
                    fresh = not feed.stale and feed.last_valid_tick_at is not None
                    freshness = DependencyHealth(
                        status="healthy" if fresh else "degraded",
                        detail=None if fresh else "No fresh valid market tick is available.",
                        last_success_at=feed.last_valid_tick_at,
                    )

            if settings.market_watch_symbols:
                task_status = service.watch_task_status(settings.market_watch_symbols)
                running = sum(task_status.values())
                expected = len(settings.market_watch_symbols)
                all_running = expected > 0 and running == expected
                worker = DependencyHealth(
                    status="healthy" if all_running else "degraded",
                    detail=f"{running} of {expected} configured symbol tasks are running.",
                    state="running" if all_running else "stopped_or_missing",
                )

    background_jobs = DependencyHealth(
        status="not_observed",
        detail="Scheduled GitHub Actions jobs are external to this API process.",
    )
    dependencies = (database, provider, freshness, worker)
    overall = (
        "degraded"
        if any(item.status == "degraded" for item in dependencies)
        else "healthy"
    )
    return DependencyHealthResponse(
        checked_at=datetime.now(UTC),
        status=overall,
        api=DependencyHealth(status="healthy"),
        database=database,
        provider=provider,
        market_data_freshness=freshness,
        ingestion_worker=worker,
        background_jobs=background_jobs,
    )
