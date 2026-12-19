"""Bounded scheduled ingestion entry point for one public Deriv instrument."""
import argparse
import asyncio
import json
import logging
from datetime import UTC, datetime

from app.brokers.deriv.adapter import DerivMarketDataAdapter
from app.core.config import Settings
from app.services.market_data import MarketDataService
from app.services.postgres_market_data import PostgresMarketDataRepository

logger = logging.getLogger(__name__)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duration-seconds", type=int, default=300)
    return parser.parse_args()


async def run(duration_seconds: int) -> None:
    if duration_seconds < 60 or duration_seconds > 300:
        raise ValueError("Scheduled ingestion duration must be between 60 and 300 seconds.")
    settings = Settings()
    if not settings.market_data_enabled or not settings.market_persistence_enabled:
        raise RuntimeError("Scheduled ingestion requires market data and persistence enabled.")
    if settings.market_watch_symbols != ("1HZ100V",):
        raise RuntimeError("Scheduled pilot is restricted to the single symbol 1HZ100V.")
    if settings.database_url is None:
        raise RuntimeError("BT_DATABASE_URL must be configured as a GitHub Actions secret.")

    repository = PostgresMarketDataRepository(
        settings.database_url.get_secret_value(), min_pool_size=1, max_pool_size=1
    )
    adapter = DerivMarketDataAdapter(websocket_url=settings.deriv_public_ws_url)
    service = MarketDataService(
        adapter,
        stale_after_seconds=settings.market_stale_after_seconds,
        reconnect_initial_seconds=settings.market_reconnect_initial_seconds,
        reconnect_max_seconds=settings.market_reconnect_max_seconds,
        persistence=repository,
    )
    started_at = datetime.now(UTC)
    result = "failed"
    failure_reason: str | None = None
    persistence_healthy: bool | None = None
    try:
        await repository.connect()
        persistence_healthy = await repository.health_check()
        await service.start()
        watch_task = service.watch("1HZ100V")
        logger.info(
            "scheduled_market_ingestion_started",
            extra={"symbol": "1HZ100V", "duration_seconds": duration_seconds},
        )
        deadline = asyncio.get_running_loop().time() + duration_seconds
        while asyncio.get_running_loop().time() < deadline:
            await asyncio.sleep(
                min(5.0, max(0.0, deadline - asyncio.get_running_loop().time()))
            )
            if watch_task.done():
                exception = (
                    watch_task.exception() if not watch_task.cancelled() else None
                )
                failure_reason = (
                    f"watch_task_stopped:{type(exception).__name__}"
                    if exception
                    else "watch_task_stopped"
                )
                raise RuntimeError(
                    "Scheduled market-data watch stopped before its time limit."
                )

        last_tick_at = service.monitor.last_valid_tick_at
        now = datetime.now(UTC)
        tick_age = (now - last_tick_at).total_seconds() if last_tick_at else None
        if last_tick_at is None:
            failure_reason = "no_valid_tick_received"
            raise RuntimeError(
                "No valid market tick was received during the scheduled window."
            )
        if (
            tick_age is None
            or tick_age < 0
            or tick_age > settings.market_stale_after_seconds
        ):
            failure_reason = "final_tick_stale"
            raise RuntimeError(
                f"The latest scheduled-window tick is stale (age_seconds={tick_age!r}, "
                f"threshold_seconds={settings.market_stale_after_seconds})."
            )
        result = "passed"
        logger.info(
            "scheduled_market_ingestion_completed",
            extra={
                "symbol": "1HZ100V",
                "last_tick_received_at": last_tick_at.isoformat(),
            },
        )
    except Exception as exc:
        if failure_reason is None:
            failure_reason = f"{type(exc).__name__}:{str(exc)[:200]}"
        raise
    finally:
        last_tick_at = service.monitor.last_valid_tick_at
        now = datetime.now(UTC)
        diagnostic = {
            "event": "scheduled_market_ingestion_diagnostic",
            "symbol": "1HZ100V",
            "duration_seconds": duration_seconds,
            "elapsed_seconds": round((now - started_at).total_seconds(), 3),
            "accepted_ticks": service.accepted_tick_count,
            "persisted_ticks": service.persisted_tick_count,
            "last_tick_received_at": last_tick_at.isoformat() if last_tick_at else None,
            "last_tick_age_seconds": (
                round((now - last_tick_at).total_seconds(), 3)
                if last_tick_at
                else None
            ),
            "stale_threshold_seconds": settings.market_stale_after_seconds,
            "reconnect_count": service.monitor.reconnect_count,
            "feed_state": service.monitor.state.value,
            "watch_task_done": bool(
                service._tasks.get("1HZ100V")
                and service._tasks["1HZ100V"].done()
            ),
            "persistence_healthy_at_start": persistence_healthy,
            "failure_reason": failure_reason,
            "result": result,
        }
        logger.info(json.dumps(diagnostic, sort_keys=True))
        try:
            await service.close()
        finally:
            await repository.close()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    asyncio.run(run(parse_args().duration_seconds))


if __name__ == "__main__":
    main()
