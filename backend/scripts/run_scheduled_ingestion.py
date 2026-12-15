"""Bounded scheduled ingestion entry point for one public Deriv instrument."""
import argparse
import asyncio
import logging
from datetime import UTC, datetime, timedelta

from app.brokers.deriv.adapter import DerivMarketDataAdapter
from app.core.config import Settings
from app.services.market_data import MarketDataService
from app.services.postgres_market_data import PostgresMarketDataRepository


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
    service = MarketDataService(
        DerivMarketDataAdapter(websocket_url=settings.deriv_public_ws_url),
        stale_after_seconds=settings.market_stale_after_seconds,
        reconnect_initial_seconds=settings.market_reconnect_initial_seconds,
        reconnect_max_seconds=settings.market_reconnect_max_seconds,
        persistence=repository,
    )
    try:
        await repository.connect()
        await service.start()
        watch_task = service.watch("1HZ100V")
        logging.getLogger(__name__).info(
            "scheduled_market_ingestion_started",
            extra={"symbol": "1HZ100V", "duration_seconds": duration_seconds},
        )
        for _ in range(duration_seconds):
            await asyncio.sleep(1)
            if watch_task.done():
                raise RuntimeError("Scheduled market-data watch stopped before its time limit.")
        last_tick_at = service.monitor.last_valid_tick_at
        if last_tick_at is None:
            raise RuntimeError("No valid market tick was received during the scheduled window.")
        if datetime.now(UTC) - last_tick_at > timedelta(
            seconds=settings.market_stale_after_seconds
        ):
            raise RuntimeError("The latest scheduled-window tick is stale.")
        logging.getLogger(__name__).info(
            "scheduled_market_ingestion_completed",
            extra={
                "symbol": "1HZ100V",
                "last_tick_received_at": last_tick_at.isoformat(),
            },
        )
    finally:
        try:
            await service.close()
        finally:
            await repository.close()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    asyncio.run(run(parse_args().duration_seconds))


if __name__ == "__main__":
    main()
