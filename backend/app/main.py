"""FastAPI application factory and ASGI entry point."""
import logging
import re
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint

from app.api.router import api_router
from app.brokers.deriv.adapter import DerivMarketDataAdapter
from app.core.config import Settings, get_settings
from app.core.logging import configure_logging
from app.services.market_data import MarketDataService
from app.services.postgres_market_data import (
    PersistenceError,
    PostgresMarketDataRepository,
)

logger = logging.getLogger("binarytrader.http")
REQUEST_ID_PATTERN = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")


class RequestContextMiddleware(BaseHTTPMiddleware):
    """Add a safe correlation ID and log request timing without request bodies."""

    def __init__(self, app: FastAPI, header_name: str) -> None:
        super().__init__(app)
        self.header_name = header_name

    async def dispatch(
        self, request: Request, call_next: RequestResponseEndpoint
    ) -> Response:
        supplied = request.headers.get(self.header_name, "")
        request_id = (
            supplied if REQUEST_ID_PATTERN.fullmatch(supplied) else str(uuid.uuid4())
        )
        started = time.perf_counter()
        try:
            response = await call_next(request)
        except Exception:
            logger.error("unhandled_http_error", extra={"request_id": request_id})
            response = JSONResponse(
                status_code=500,
                content={
                    "error": {
                        "code": "INTERNAL_SERVER_ERROR",
                        "message": "An unexpected error occurred.",
                    }
                },
            )

        response.headers[self.header_name] = request_id
        logger.info(
            "http_request",
            extra={
                "request_id": request_id,
                "method": request.method,
                "path": request.url.path,
                "status_code": response.status_code,
                "duration_ms": round((time.perf_counter() - started) * 1000, 2),
            },
        )
        return response


def create_app(settings: Settings | None = None) -> FastAPI:
    """Create an independently configurable FastAPI application."""
    resolved = settings or get_settings()
    configure_logging(resolved.log_level)

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        service = getattr(application.state, "market_data_service", None)
        repository: PostgresMarketDataRepository | None = None
        owns_service = False
        try:
            if resolved.market_persistence_enabled:
                if resolved.database_url is None:
                    raise RuntimeError("BT_DATABASE_URL is required for market persistence.")
                if service is not None:
                    raise RuntimeError(
                        "A preconfigured market-data service cannot be reused with persistence."
                    )
                repository = PostgresMarketDataRepository(
                    resolved.database_url.get_secret_value(),
                    min_pool_size=resolved.database_pool_min_size,
                    max_pool_size=resolved.database_pool_max_size,
                )
                # Fail startup rather than advertise durable ingestion without a
                # working database connection.
                await repository.connect()
                application.state.market_data_repository = repository

            if service is None and resolved.market_data_enabled:
                adapter = DerivMarketDataAdapter(
                    websocket_url=resolved.deriv_public_ws_url,
                )
                service = MarketDataService(
                    adapter=adapter,
                    stale_after_seconds=resolved.market_stale_after_seconds,
                    reconnect_initial_seconds=resolved.market_reconnect_initial_seconds,
                    reconnect_max_seconds=resolved.market_reconnect_max_seconds,
                    persistence=repository,
                    catalogue_refresh_seconds=resolved.market_catalogue_refresh_seconds,
                )
                application.state.market_data_service = service
                owns_service = True
                try:
                    await service.start()
                    for symbol in resolved.market_watch_symbols:
                        service.watch(symbol)
                except PersistenceError:
                    logger.error("market_data_persistence_startup_failed", exc_info=False)
                    raise
                except Exception:
                    logger.warning("market_data_startup_degraded", exc_info=False)
                    service.monitor.mark_degraded()
            yield
        finally:
            if owns_service and service is not None:
                await service.close()
                application.state.market_data_service = None
            if repository is not None:
                await repository.close()
                application.state.market_data_repository = None

    app = FastAPI(
        title="BinaryTrader API",
        version="0.1.0",
        description=(
            "Read-only market-data API. Authenticated trading and order execution are disabled."
        ),
        docs_url="/docs" if resolved.environment != "production" else None,
        redoc_url=None,
        lifespan=lifespan,
    )
    app.state.settings = resolved
    app.state.market_data_repository = None
    app.add_middleware(
        RequestContextMiddleware,
        header_name=resolved.request_id_header,
    )

    if resolved.allowed_origins:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=list(resolved.allowed_origins),
            allow_credentials=False,
            allow_methods=["GET", "HEAD", "OPTIONS"],
            allow_headers=["Accept", "Content-Type", resolved.request_id_header],
        )

    @app.exception_handler(RequestValidationError)
    async def validation_error_handler(
        request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        del request, exc
        return JSONResponse(
            status_code=422,
            content={
                "error": {
                    "code": "VALIDATION_ERROR",
                    "message": "The request did not match the expected schema.",
                }
            },
        )

    app.include_router(api_router, prefix=resolved.api_prefix)
    return app


app = create_app()
