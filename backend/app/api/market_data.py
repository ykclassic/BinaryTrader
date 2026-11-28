"""Read-only market discovery and feed observability endpoints."""
from typing import cast

from fastapi import APIRouter, HTTPException, Request, status

from app.domain.models import FeedStatus, Instrument
from app.services.market_data import MarketDataService

router = APIRouter(prefix="/market", tags=["market-data"])


def _service(request: Request) -> MarketDataService:
    service = cast(\n        MarketDataService | None, getattr(request.app.state, "market_data_service", None)\n    )
    if service is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail={
                "code": "MARKET_DATA_DISABLED",
                "message": "Public market data is not enabled on this deployment.",
            },
        )
    return service


@router.get("/instruments", response_model=list[Instrument])
async def list_instruments(request: Request, refresh: bool = False) -> list[Instrument]:
    """Return provider-discovered instruments; refresh can force a provider query."""
    try:
        return list(await _service(request).list_instruments(refresh=refresh))
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail={
                "code": "MARKET_DATA_PROVIDER_UNAVAILABLE",
                "message": "Instrument discovery is temporarily unavailable.",
            },
        ) from exc


@router.get("/feed-status", response_model=FeedStatus)
async def feed_status(request: Request) -> FeedStatus:
    """Return normalized feed connection and freshness status."""
    return await _service(request).get_feed_status()
