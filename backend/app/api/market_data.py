"""Read-only market discovery, history, streaming and feed observability endpoints."""
import logging
from collections.abc import AsyncGenerator, AsyncIterator, Callable
from ipaddress import ip_address, ip_network
from threading import Lock
from typing import Any, cast

import anyio
from fastapi import APIRouter, HTTPException, Query, Request, status
from fastapi.responses import StreamingResponse
from starlette.types import Receive, Scope, Send

from app.core.config import Settings
from app.domain.models import ContractCapability, FeedStatus, Instrument, Tick
from app.services.market_data import MarketDataService

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/market", tags=["market-data"])
SSE_UPSTREAM_CLOSE_TIMEOUT_SECONDS = 5.0

# The global cap remains per application process; the per-client cap prevents
# one caller from monopolizing that shared capacity.
MAX_CONCURRENT_SSE_CONNECTIONS = 20
MAX_CONCURRENT_SSE_CONNECTIONS_PER_CLIENT = 3


class ClosingStreamingResponse(StreamingResponse):
    """Close the body iterator and release its permit across the full ASGI lifecycle."""

    def __init__(
        self,
        content: Any,
        *,
        on_close: Callable[[], None],
        **kwargs: Any,
    ) -> None:
        super().__init__(content, **kwargs)
        self._on_close = on_close
        self._permit_released = False

    def _release_permit_once(self) -> None:
        if not self._permit_released:
            self._permit_released = True
            self._on_close()

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            await super().__call__(scope, receive, send)
        finally:
            # Starlette may raise ClientDisconnect before running BackgroundTask
            # when ASGI send fails (spec 2.4+). Release synchronously here so
            # cancellation and send errors cannot leak a limiter slot.
            self._release_permit_once()

    async def stream_response(self, send: Send) -> None:
        try:
            await super().stream_response(send)
        finally:
            close = getattr(self.body_iterator, "aclose", None)
            if close is not None:
                try:
                    # StreamingResponse can be cancelled while awaiting ASGI send,
                    # between async-generator yields. async-for does not guarantee
                    # closing that suspended generator, so close it explicitly.
                    with anyio.CancelScope(shield=True):
                        with anyio.fail_after(SSE_UPSTREAM_CLOSE_TIMEOUT_SECONDS):
                            await close()
                except TimeoutError:
                    logger.warning("sse_body_iterator_close_timed_out")
                except Exception as exc:
                    logger.warning(
                        "sse_body_iterator_close_failed",
                        extra={"error_type": type(exc).__name__},
                    )


class SSEConnectionLimiter:
    """Thread-safe global and per-client limiter for active SSE responses."""

    def __init__(
        self,
        limit: int = MAX_CONCURRENT_SSE_CONNECTIONS,
        per_client_limit: int = MAX_CONCURRENT_SSE_CONNECTIONS_PER_CLIENT,
    ) -> None:
        if limit < 1 or per_client_limit < 1:
            raise ValueError("SSE connection limits must be positive.")
        self.limit = limit
        self.per_client_limit = per_client_limit
        self._active = 0
        self._active_by_client: dict[str, int] = {}
        self._lock = Lock()

    def try_acquire(self, client_id: str = "__default__") -> bool:
        with self._lock:
            client_active = self._active_by_client.get(client_id, 0)
            if self._active >= self.limit or client_active >= self.per_client_limit:
                return False
            self._active += 1
            self._active_by_client[client_id] = client_active + 1
            return True

    def release(self, client_id: str = "__default__") -> None:
        with self._lock:
            client_active = self._active_by_client.get(client_id, 0)
            if client_active <= 0 or self._active <= 0:
                raise RuntimeError("SSE connection limiter release without acquisition.")
            self._active -= 1
            if client_active == 1:
                self._active_by_client.pop(client_id)
            else:
                self._active_by_client[client_id] = client_active - 1

    @property
    def active(self) -> int:
        with self._lock:
            return self._active

    def active_for(self, client_id: str) -> int:
        with self._lock:
            return self._active_by_client.get(client_id, 0)


def _client_identity(request: Request) -> str:
    """Use the direct peer unless it is an explicitly configured trusted proxy."""
    peer_host = request.client.host if request.client is not None else ""
    try:
        peer = ip_address(peer_host)
    except ValueError:
        return "unknown"

    settings = cast(Settings, request.app.state.settings)
    trusted = tuple(ip_network(value, strict=False) for value in settings.trusted_proxy_hosts)
    if not any(peer in network for network in trusted):
        return str(peer)

    forwarded = request.headers.get("x-forwarded-for", "")
    if not forwarded:
        return str(peer)
    parts = [part.strip() for part in forwarded.split(",")]
    if not parts or len(parts) > 16:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail={"code": "INVALID_FORWARDED_CLIENT_CHAIN"},
        )
    try:
        chain = [ip_address(part) for part in parts]
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail={"code": "INVALID_FORWARDED_CLIENT_CHAIN"},
        ) from exc

    chain.append(peer)
    while len(chain) > 1 and any(chain[-1] in network for network in trusted):
        chain.pop()
    return str(chain[-1])


def _sse_limiter(request: Request) -> SSEConnectionLimiter:
    limiter = getattr(request.app.state, "sse_connection_limiter", None)
    if limiter is None:
        limiter = SSEConnectionLimiter()
        request.app.state.sse_connection_limiter = limiter
    return cast(SSEConnectionLimiter, limiter)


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
    limiter = _sse_limiter(request)
    client_id = _client_identity(request)
    if not limiter.try_acquire(client_id):
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail={
                "code": "SSE_CONNECTION_LIMIT_REACHED",
                "message": "The live stream connection limit has been reached.",
            },
            headers={"Retry-After": "5"},
        )

    async def events() -> AsyncIterator[str]:
        subscription = cast(
            AsyncGenerator[Tick, None], service.adapter.subscribe_ticks(symbol)
        )
        try:
            async for tick in subscription:
                if not service.monitor.record_tick(tick):
                    continue
                service.monitor.mark_stream_recovered()
                yield f"event: tick\ndata: {tick.model_dump_json()}\n\n"
        except Exception:
            yield 'event: feed_error\ndata: {"code":"LIVE_FEED_UNAVAILABLE"}\n\n'
        finally:
            # Response cancellation must not interrupt closure of the nested
            # provider iterator. Bound cleanup so a broken provider cannot
            # indefinitely delay request-task cancellation.
            try:
                with anyio.CancelScope(shield=True):
                    with anyio.fail_after(SSE_UPSTREAM_CLOSE_TIMEOUT_SECONDS):
                        await subscription.aclose()
            except TimeoutError:
                logger.warning(
                    "sse_upstream_iterator_close_timed_out",
                    extra={"symbol": symbol},
                )
            except Exception as exc:
                logger.warning(
                    "sse_upstream_iterator_close_failed",
                    extra={"symbol": symbol, "error_type": type(exc).__name__},
                )

    return ClosingStreamingResponse(
        events(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "X-Accel-Buffering": "no",
            "Connection": "keep-alive",
        },
        on_close=lambda: limiter.release(client_id),
    )
