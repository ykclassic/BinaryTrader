"""Read-only market discovery, history, streaming and feed observability endpoints."""
from collections.abc import AsyncIterator
from typing import cast

from fastapi import APIRouter, HTTPException, Query, Request, status
from fastapi.responses import StreamingResponse

from app.domain.models import ContractCapability, FeedStatus, Instrument, Tick
from app.services.market_data import MarketDataService

router = APIRouter(prefix="/market", tags=["market-data"])


def _service(request: Request) -> MarketDataService:
    service = cast(
        MarketDataService | None,
        getattr(request.app.state, "market_data_service", None),
    )
    if service is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail={
                "code": "MARKET_DATA_DISABLED",
                "message": "Public market data is not enabled on this deployment.",
            },
        )
    return service


async def _require_active_instrument(service: MarketDataService, symbol: str) -> None:
    """Require provider discovery to succeed and the requested symbol to be active."""
    try:
        instruments = await service.list_instruments()
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail={"code": "MARKET_DATA_PROVIDER_UNAVAILABLE"},
        ) from exc

    if not any(item.symbol == symbol and item.is_active for item in instruments):
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={"code": "INSTRUMENT_NOT_FOUND"},
        )


@router.get("/instruments", response_model=list[Instrument])
async def list_instruments(request: Request, refresh: bool = False) -> list[Instrument]:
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
    return await _service(request).get_feed_status()


@router.get("/instruments/{symbol}/contracts", response_model=list[ContractCapability])
async def contract_capabilities(request: Request, symbol: str) -> list[ContractCapability]:
    service = _service(request)
    await _require_active_instrument(service, symbol)
    try:
        return list(await service.adapter.get_contract_capabilities(symbol))
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail={"code": "CAPABILITY_DISCOVERY_UNAVAILABLE"},
        ) from exc


@router.get("/instruments/{symbol}/history", response_model=list[Tick])
async def historical_ticks(
    request: Request, symbol: str, count: int = Query(default=100, ge=1, le=5000)
) -> list[Tick]:
    service = _service(request)
    await _require_active_instrument(service, symbol)
    try:
        return list(await service.adapter.get_historical_ticks(symbol, count=count))
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail={"code": "HISTORICAL_DATA_UNAVAILABLE"},
        ) from exc


@router.get("/instruments/{symbol}/stream")
async def live_ticks(request: Request, symbol: str) -> StreamingResponse:
    """Proxy normalized ticks as SSE; browser never opens a broker connection."""
    service = _service(request)
    await _require_active_instrument(service, symbol)

    async def events() -> AsyncIterator[str]:
        try:
            async for tick in service.adapter.subscribe_ticks(symbol):
                if not service.monitor.record_tick(tick):
                    continue
                service.monitor.mark_stream_recovered()
                yield f"event: tick\\ndata: {tick.model_dump_json()}\\n\\n"
        except Exception:
            yield 'event: feed_error\\ndata: {"code":"LIVE_FEED_UNAVAILABLE"}\\n\\n'

    return StreamingResponse(
        events(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "X-Accel-Buffering": "no",
            "Connection": "keep-alive",
        },
    )
