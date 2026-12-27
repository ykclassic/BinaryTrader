"""Real PostgreSQL contract tests using a disposable CI database."""
from __future__ import annotations

import os
import uuid
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import asyncpg
import pytest
import pytest_asyncio

from app.domain.models import Instrument, Tick
from app.services.postgres_market_data import PostgresMarketDataRepository


@pytest_asyncio.fixture
async def postgres_pool():
    database_url = os.getenv("BT_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("BT_TEST_DATABASE_URL is not configured.")

    connection = await asyncpg.connect(database_url)
    try:
        migration_path = Path(__file__).parents[1] / "migrations" / "0001_historical_market_data.sql"
        await connection.execute(migration_path.read_text(encoding="utf-8"))
    finally:
        await connection.close()

    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=2)
    try:
        yield pool
    finally:
        await pool.close()


@pytest.mark.asyncio
async def test_quality_event_round_trip_and_database_constraints(postgres_pool) -> None:
    provider = f"it_{uuid.uuid4().hex[:16]}"
    symbol = f"IT_{uuid.uuid4().hex[:16]}"
    instrument = Instrument(
        provider=provider,
        symbol=symbol,
        display_name="PostgreSQL integration fixture",
        market="synthetic",
        is_active=True,
    )
    tick_time = datetime.now(UTC)
    tick = Tick(
        provider=provider,
        symbol=symbol,
        quote=Decimal("1.2345"),
        provider_timestamp=tick_time,
        received_at=tick_time,
    )
    repository = PostgresMarketDataRepository(
        "postgresql://integration:unused@localhost/binarytrader?sslmode=require"
    )
    repository._pool = postgres_pool

    source_id: int | None = None
    instrument_id: int | None = None
    try:
        await repository.upsert_instruments((instrument,))
        source_id = repository._source_ids[provider]
        instrument_id = repository._instrument_ids[(provider, symbol)]

        details = {
            "symbol": symbol,
            "reason": "provider_timestamp_regression",
            "previous_provider_timestamp": tick_time.isoformat(),
        }
        await repository.persist_quality_event(
            tick,
            event_type="out_of_order_tick",
            severity="warning",
            details=details,
        )

        row = await postgres_pool.fetchrow(
            """
            SELECT source_id, instrument_id, event_type, severity,
                   provider_event_at, received_at, details, observed_at
            FROM data_quality_events
            WHERE source_id = $1 AND instrument_id = $2
              AND event_type = 'out_of_order_tick'
            ORDER BY id DESC
            LIMIT 1
            """,
            source_id,
            instrument_id,
        )
        assert row is not None
        assert row["source_id"] == source_id
        assert row["instrument_id"] == instrument_id
        assert row["severity"] == "warning"
        assert row["provider_event_at"] == tick.provider_timestamp
        assert row["received_at"] == tick.received_at
        assert row["details"] == details
        assert row["observed_at"] is not None

        async with postgres_pool.acquire() as connection:
            with pytest.raises(asyncpg.CheckViolationError):
                await connection.execute(
                    """
                    INSERT INTO data_quality_events (
                        source_id, instrument_id, event_type, severity, details
                    ) VALUES ($1, $2, 'invalid_severity', 'fatal', '{}'::jsonb)
                    """,
                    source_id,
                    instrument_id,
                )
            with pytest.raises(asyncpg.CheckViolationError):
                await connection.execute(
                    """
                    INSERT INTO data_quality_events (
                        source_id, instrument_id, event_type, severity, details
                    ) VALUES ($1, $2, 'invalid_details', 'warning', '[]'::jsonb)
                    """,
                    source_id,
                    instrument_id,
                )
    finally:
        if source_id is not None:
            await postgres_pool.execute(
                "DELETE FROM data_quality_events WHERE source_id = $1",
                source_id,
            )
        if instrument_id is not None:
            await postgres_pool.execute(
                "DELETE FROM ingestion_checkpoints WHERE instrument_id = $1",
                instrument_id,
            )
            await postgres_pool.execute(
                "DELETE FROM market_ticks WHERE instrument_id = $1",
                instrument_id,
            )
            await postgres_pool.execute(
                "DELETE FROM market_instruments WHERE id = $1",
                instrument_id,
            )
        if source_id is not None:
            await postgres_pool.execute(
                "DELETE FROM market_data_sources WHERE id = $1",
                source_id,
            )
