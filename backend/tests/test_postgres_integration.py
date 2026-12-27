"""Real PostgreSQL contract tests using a disposable CI database."""
from __future__ import annotations

import json
import os
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import asyncpg
import pytest
import pytest_asyncio

from app.domain.models import Instrument, Tick
from app.services.postgres_market_data import PersistenceError, PostgresMarketDataRepository


@pytest_asyncio.fixture
async def postgres_pools() -> AsyncIterator[tuple[asyncpg.Pool, asyncpg.Pool]]:
    database_url = os.getenv("BT_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("BT_TEST_DATABASE_URL is not configured.")

    connection = await asyncpg.connect(database_url)
    try:
        migration_dir = Path(__file__).parents[1] / "migrations"
        migration_1 = migration_dir / "0001_historical_market_data.sql"
        migration_2 = migration_dir / "0002_quality_event_runtime_insert.sql"
        await connection.execute(migration_1.read_text(encoding="utf-8"))
        await connection.execute(
            """
            DO $$
            BEGIN
                IF NOT EXISTS (
                    SELECT 1 FROM pg_roles WHERE rolname = 'binarytrader_app'
                ) THEN
                    CREATE ROLE binarytrader_app NOLOGIN;
                END IF;
            END
            $$;
            """
        )
        await connection.execute(
            """
            GRANT USAGE ON SCHEMA public TO binarytrader_app;
            GRANT INSERT, SELECT, UPDATE ON TABLE
                public.market_data_sources,
                public.market_instruments,
                public.market_ticks,
                public.ingestion_checkpoints
            TO binarytrader_app;
            GRANT USAGE, SELECT ON SEQUENCE
                public.market_data_sources_id_seq,
                public.market_instruments_id_seq,
                public.market_ticks_id_seq
            TO binarytrader_app;
            """
        )
        migration_sql = migration_2.read_text(encoding="utf-8")
        await connection.execute(migration_sql)
        # Reapplying the grant migration must be safe and keep its ledger entry unique.
        await connection.execute(migration_sql)
    finally:
        await connection.close()

    owner_pool = await asyncpg.create_pool(database_url, min_size=1, max_size=2)

    async def assume_runtime_role(runtime_connection: asyncpg.Connection) -> None:
        await runtime_connection.execute("SET ROLE binarytrader_app")

    async def reset_runtime_role(runtime_connection: asyncpg.Connection) -> None:
        await runtime_connection.reset()
        await runtime_connection.execute("SET ROLE binarytrader_app")

    runtime_pool = await asyncpg.create_pool(
        database_url,
        min_size=1,
        max_size=2,
        init=assume_runtime_role,
        reset=reset_runtime_role,
    )
    try:
        yield owner_pool, runtime_pool
    finally:
        await runtime_pool.close()
        await owner_pool.close()


@pytest.mark.asyncio
async def test_quality_event_uses_insert_only_runtime_grants(
    postgres_pools: tuple[asyncpg.Pool, asyncpg.Pool],
) -> None:
    owner_pool, runtime_pool = postgres_pools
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
    repository._pool = runtime_pool

    source_id: int | None = None
    instrument_id: int | None = None
    try:
        assert await runtime_pool.fetchval("SELECT current_user") == "binarytrader_app"
        await repository.upsert_instruments((instrument,))
        assert await runtime_pool.fetchval("SELECT current_user") == "binarytrader_app"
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

        row = await owner_pool.fetchrow(
            """
            SELECT source_id, instrument_id, event_type, severity,
                   provider_event_at, received_at, details, observed_at
            FROM public.data_quality_events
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
        stored_details = row["details"]
        if isinstance(stored_details, str):
            stored_details = json.loads(stored_details)
        assert stored_details == details
        assert row["observed_at"] is not None

        grants = await owner_pool.fetchrow(
            """
            SELECT
                has_table_privilege(
                    'binarytrader_app', 'public.data_quality_events', 'INSERT'
                ) AS can_insert,
                has_table_privilege(
                    'binarytrader_app', 'public.data_quality_events', 'SELECT'
                ) AS can_select,
                has_table_privilege(
                    'binarytrader_app', 'public.data_quality_events', 'UPDATE'
                ) AS can_update,
                has_table_privilege(
                    'binarytrader_app', 'public.data_quality_events', 'DELETE'
                ) AS can_delete,
                has_sequence_privilege(
                    'binarytrader_app',
                    'public.data_quality_events_id_seq',
                    'USAGE'
                ) AS can_use_identity_sequence
            """
        )
        assert grants["can_insert"] is True
        assert grants["can_select"] is False
        assert grants["can_update"] is False
        assert grants["can_delete"] is False
        assert grants["can_use_identity_sequence"] is True

        migration_count = await owner_pool.fetchval(
            """
            SELECT count(*)
            FROM public.schema_migrations
            WHERE version = '0002_bt_p2_003c_quality_event_insert'
            """
        )
        assert migration_count == 1

        with pytest.raises(asyncpg.CheckViolationError):
            await owner_pool.execute(
                """
                INSERT INTO public.data_quality_events (
                    source_id, instrument_id, event_type, severity, details
                ) VALUES ($1, $2, 'invalid_severity', 'fatal', '{}'::jsonb)
                """,
                source_id,
                instrument_id,
            )
        with pytest.raises(asyncpg.CheckViolationError):
            await owner_pool.execute(
                """
                INSERT INTO public.data_quality_events (
                    source_id, instrument_id, event_type, severity, details
                ) VALUES ($1, $2, 'invalid_details', 'warning', '[]'::jsonb)
                """,
                source_id,
                instrument_id,
            )
    finally:
        if source_id is not None:
            await owner_pool.execute(
                "DELETE FROM public.data_quality_events WHERE source_id = $1",
                source_id,
            )
        if instrument_id is not None:
            await owner_pool.execute(
                "DELETE FROM public.ingestion_checkpoints WHERE instrument_id = $1",
                instrument_id,
            )
            await owner_pool.execute(
                "DELETE FROM public.market_ticks WHERE instrument_id = $1",
                instrument_id,
            )
            await owner_pool.execute(
                "DELETE FROM public.market_instruments WHERE id = $1",
                instrument_id,
            )
        if source_id is not None:
            await owner_pool.execute(
                "DELETE FROM public.market_data_sources WHERE id = $1",
                source_id,
            )


@pytest.mark.asyncio
async def test_tick_deduplication_and_checkpoint_rollback_are_atomic(
    postgres_pools: tuple[asyncpg.Pool, asyncpg.Pool],
) -> None:
    owner_pool, runtime_pool = postgres_pools
    provider = f"it_{uuid.uuid4().hex[:16]}"
    symbol = f"IT_{uuid.uuid4().hex[:16]}"
    instrument = Instrument(
        provider=provider,
        symbol=symbol,
        display_name="PostgreSQL tick integration fixture",
        market="synthetic",
        is_active=True,
    )
    tick_time = datetime.now(UTC)
    first_tick = Tick(
        provider=provider,
        symbol=symbol,
        quote=Decimal("1.2345"),
        provider_timestamp=tick_time,
        received_at=tick_time,
        sequence=101,
    )
    repository = PostgresMarketDataRepository(
        "postgresql://integration:unused@localhost/binarytrader?sslmode=require"
    )
    repository._pool = runtime_pool

    source_id: int | None = None
    instrument_id: int | None = None
    try:
        await repository.upsert_instruments((instrument,))
        assert await runtime_pool.fetchval("SELECT current_user") == "binarytrader_app"
        source_id = repository._source_ids[provider]
        instrument_id = repository._instrument_ids[(provider, symbol)]

        assert await repository.persist_tick(first_tick) is True
        assert await repository.persist_tick(first_tick) is False

        # Without a provider sequence, identical quote/time pairs may be
        # legitimate separate observations and must not be deduplicated.
        unsequenced_tick = first_tick.model_copy(update={"sequence": None})
        assert await repository.persist_tick(unsequenced_tick) is True
        assert await repository.persist_tick(unsequenced_tick) is True

        persisted_count = await owner_pool.fetchval(
            """
            SELECT count(*)
            FROM public.market_ticks
            WHERE instrument_id = $1
            """,
            instrument_id,
        )
        assert persisted_count == 3

        checkpoint = await owner_pool.fetchrow(
            """
            SELECT last_provider_event_at, last_provider_sequence, last_received_at
            FROM public.ingestion_checkpoints
            WHERE instrument_id = $1
            """,
            instrument_id,
        )
        assert checkpoint is not None
        assert checkpoint["last_provider_event_at"] == tick_time
        assert checkpoint["last_provider_sequence"] == 101
        assert checkpoint["last_received_at"] == tick_time

        await owner_pool.execute(
            """
            CREATE OR REPLACE FUNCTION public.bt_test_reject_checkpoint()
            RETURNS trigger
            LANGUAGE plpgsql
            AS $function$
            BEGIN
                IF NEW.last_provider_sequence = 999 THEN
                    RAISE EXCEPTION 'intentional checkpoint failure';
                END IF;
                RETURN NEW;
            END;
            $function$;
            """
        )
        await owner_pool.execute(
            """
            CREATE TRIGGER bt_test_reject_checkpoint
            BEFORE INSERT OR UPDATE ON public.ingestion_checkpoints
            FOR EACH ROW
            EXECUTE FUNCTION public.bt_test_reject_checkpoint();
            """
        )

        failing_tick = first_tick.model_copy(
            update={
                "sequence": 999,
                "provider_timestamp": tick_time + timedelta(seconds=1),
                "received_at": tick_time + timedelta(seconds=1),
            }
        )
        with pytest.raises(PersistenceError, match="could not be durably persisted"):
            await repository.persist_tick(failing_tick)

        after_failure_count = await owner_pool.fetchval(
            """
            SELECT count(*)
            FROM public.market_ticks
            WHERE instrument_id = $1
            """,
            instrument_id,
        )
        assert after_failure_count == 3

        checkpoint_after_failure = await owner_pool.fetchrow(
            """
            SELECT last_provider_event_at, last_provider_sequence, last_received_at
            FROM public.ingestion_checkpoints
            WHERE instrument_id = $1
            """,
            instrument_id,
        )
        assert checkpoint_after_failure is not None
        assert checkpoint_after_failure["last_provider_event_at"] == tick_time
        assert checkpoint_after_failure["last_provider_sequence"] == 101
        assert checkpoint_after_failure["last_received_at"] == tick_time
    finally:
        await owner_pool.execute(
            """
            DROP TRIGGER IF EXISTS bt_test_reject_checkpoint
            ON public.ingestion_checkpoints
            """
        )
        await owner_pool.execute(
            "DROP FUNCTION IF EXISTS public.bt_test_reject_checkpoint()"
        )
        if source_id is not None:
            await owner_pool.execute(
                "DELETE FROM public.data_quality_events WHERE source_id = $1",
                source_id,
            )
        if instrument_id is not None:
            await owner_pool.execute(
                "DELETE FROM public.ingestion_checkpoints WHERE instrument_id = $1",
                instrument_id,
            )
            await owner_pool.execute(
                "DELETE FROM public.market_ticks WHERE instrument_id = $1",
                instrument_id,
            )
            await owner_pool.execute(
                "DELETE FROM public.market_instruments WHERE id = $1",
                instrument_id,
            )
        if source_id is not None:
            await owner_pool.execute(
                "DELETE FROM public.market_data_sources WHERE id = $1",
                source_id,
            )
