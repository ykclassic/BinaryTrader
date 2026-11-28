"""Process health endpoints."""
from fastapi import APIRouter
from pydantic import BaseModel

router = APIRouter(prefix="/health", tags=["health"])


class HealthResponse(BaseModel):
    status: str


@router.get("/live", response_model=HealthResponse, summary="Process liveness")
async def live() -> HealthResponse:
    """Report that the API process is alive; performs no dependency checks."""
    return HealthResponse(status="ok")


@router.get("/ready", response_model=HealthResponse, summary="Process readiness")
async def ready() -> HealthResponse:
    """Report readiness while this service has no required external dependencies."""
    # Add real dependency checks before external services become mandatory.
    return HealthResponse(status="ready")
