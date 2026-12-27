"""PostgreSQL repository configuration and persistence contract tests."""
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from app.domain.models import Instrument, Tick
from app.services.postgres_market_data import (
    PersistenceError,
    PostgresMarketDataRepository,
    _secure_dsn,
)


class FakeTransaction:
    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, traceback):
        return False


class FakeConnection:
    def __init__(self, *, duplicate_tick: bool = False, fail_write: bool = False) -> None:
        self.duplicate_tick = duplicate_tick
        self.fail_write = fail_write
        self.fetch_calls: list[tuple[str, tuple[object, ...]]] = []
        self.execute_calls: list[tuple[str, tuple[object, ...]]] = []

    def transaction(self):
        return FakeTransaction()

    async def fetchval(self, query: str, *args: object):
        self.fetch_calls.append((query, args))
        if query.strip() == "SELECT 1":
            return 1
        if "INSERT INTO market_data_sources" in query:
            return 7
        if "INSERT INTO market_instruments" in query:
            return 11
        if "INSERT INTO market_ticks" in query:
            if self.fail_write:
                raise RuntimeError("database write failed")
            return None if self.duplicate_tick else 42
        raise AssertionError(f"Unexpected fetchval query: {query}")

    async def execute(self, query: str, *args: object):
        self.execute_calls.append((query, args))
        if self.fail_write:
            raise RuntimeError("database write failed")
        return "INSERT 0 1"


class FakeAcquire:
    def __init__(self, connection: FakeConnection) -> None:
        self.connection = connection

    async def __aenter__(self):
        return self.connection

    async def __aexit__(self, exc_type, exc, traceback):
        return False


class FakePool:
    def __init__(self, connection: FakeConnection | None = None) -> None:
        self.connection = connection or FakeConnection()
        self.closed = False

    def acquire(self):
        return FakeAcquire(self.connection)

    async def fetchval(self, query: str):
        assert query == "SELECT 1"
        return 1

    async def close(self):
        self.closed = True


def make_instrument() -> Instrument:
    return Instrument(
        provider="deriv",
        symbol="1HZ100V",
        display_name="Volatility 100 Index",
        market="synthetic_index",
        is_active=True,
        quote_currency=None,
    )


def make_tick() -> Tick:
    return Tick(
        provider="deriv",
        symbol="1HZ100V",
        quote=Decimal("123.456789012345678901"),
        provider_timestamp=datetime(2026, 11, 30, 7, 0, tzinfo=UTC),
        received_at=datetime(2026, 11, 30, 7, 0, 1, tzinfo=UTC),
        sequence=123,
    )


def test_secure_dsn_requires_tls_and_strips_driver_unsupported_parameters() -> None:
    dsn, context = _secure_dsn(
        "postgresql://app:secret@ep-example-pooler.neon.tech/db"
        "?sslmode=require&channel_binding=require&application_name=test"
    )
    assert "secret" in dsn
    assert "sslmode" not in dsn
    assert "channel_binding" not in dsn
    assert "application_name=test" in dsn
    assert context.check_hostname is True


@pytest.mark.parametrize(
    "dsn",
    [
        "postgresql://app:secret@db.example/db",
        "postgresql://app:secret@db.example/db?sslmode=disable",
        "https://db.example/db?sslmode=require",
        "postgresql://db.example/db?sslmode=require",
    ],
)
def test_secure_dsn_rejects_insecure_or_incomplete_urls(dsn: str) -> None:
    with pytest.raises(ValueError):
        _secure_dsn(dsn)


def test_repository_rejects_invalid_pool_bounds() -> None:
    with pytest.raises(ValueError):
        PostgresMarketDataRepository(
            "postgresql://app:secret@db.example/db?sslmode=require",
            min_pool_size=3,
            max_pool_size=2,
        )


@pytest.mark.asyncio
async def test_repository_connect_upserts_instruments_and_closes(monkeypatch) -> None:
    import app.services.postgres_market_data as module

    connection = FakeConnection()
    pool = FakePool(connection)

    async def fake_create_pool(**kwargs):
        assert kwargs["min_size"] == 1
        assert kwargs["max_size"] == 3
        assert kwargs["statement_cache_size"] == 0
        assert kwargs["ssl"].check_hostname is True
        return pool

    monkeypatch.setattr(module.asyncpg, "create_pool", fake_create_pool)
    repository = PostgresMarketDataRepository(
        "postgresql://app:secret@db.example/db?sslmode=require",
    )
    await repository.connect()
    assert await repository.health_check() is True
    await repository.upsert_instruments((make_instrument(),))
    assert len(connection.fetch_calls) == 2
    assert "market_data_sources" in connection.fetch_calls[0][0]
    assert "market_instruments" in connection.fetch_calls[1][0]

    assert await repository.persist_tick(make_tick()) is True
    assert len(connection.fetch_calls) == 3
    assert "market_ticks" in connection.fetch_calls[2][0]
    assert len(connection.execute_calls) == 1
    assert "ingestion_checkpoints" in connection.execute_calls[0][0]

    await repository.close()
    assert pool.closed is True
    assert await repository.health_check() is False


@pytest.mark.asyncio
async def test_repository_deduplicates_replayed_tick() -> None:
    connection = FakeConnection(duplicate_tick=True)
    repository = PostgresMarketDataRepository(
        "postgresql://app:secret@db.example/db?sslmode=require"
    )
    repository._pool = FakePool(connection)
    await repository.upsert_instruments((make_instrument(),))
    assert await repository.persist_tick(make_tick()) is False


@pytest.mark.asyncio
async def test_repository_rejects_tick_for_unknown_instrument() -> None:
    repository = PostgresMarketDataRepository(
        "postgresql://app:secret@db.example/db?sslmode=require"
    )
    repository._pool = FakePool()
    with pytest.raises(PersistenceError, match="not persisted"):
        await repository.persist_tick(make_tick())


@pytest.mark.asyncio
async def test_repository_wraps_database_write_failure() -> None:
    connection = FakeConnection(fail_write=True)
    repository = PostgresMarketDataRepository(
        "postgresql://app:secret@db.example/db?sslmode=require"
    )
    repository._pool = FakePool(connection)
    await repository.upsert_instruments((make_instrument(),))
    with pytest.raises(PersistenceError, match="could not be durably persisted"):
        await repository.persist_tick(make_tick())


@pytest.mark.asyncio
async def test_repository_connect_failure_is_sanitized(monkeypatch) -> None:
    import app.services.postgres_market_data as module

    async def fail_create_pool(**kwargs):
        raise OSError("secret-bearing connection details")

    monkeypatch.setattr(module.asyncpg, "create_pool", fail_create_pool)
    repository = PostgresMarketDataRepository(
        "postgresql://app:secret@db.example/db?sslmode=require"
    )
    with pytest.raises(PersistenceError, match="connection failed"):
        await repository.connect()


@pytest.mark.asyncio
async def test_tick_without_provider_sequence_is_not_fingerprint_deduplicated() -> None:
    connection = FakeConnection()
    repository = PostgresMarketDataRepository(
        "postgresql://app:secret@db.example/db?sslmode=require"
    )
    repository._pool = FakePool(connection)
    await repository.upsert_instruments((make_instrument(),))
    tick = make_tick().model_copy(update={"sequence": None})
    assert await repository.persist_tick(tick) is True
    tick_insert = connection.fetch_calls[-1]
    assert "INSERT INTO market_ticks" in tick_insert[0]
    assert tick_insert[1][-1] is None


@pytest.mark.asyncio
async def test_tick_quote_must_fit_numeric_38_18_without_rounding() -> None:
    repository = PostgresMarketDataRepository(
        "postgresql://app:secret@db.example/db?sslmode=require"
    )
    repository._pool = FakePool()
    await repository.upsert_instruments((make_instrument(),))
    excessive_precision = make_tick().model_copy(
        update={"quote": Decimal("1.0000000000000000001")}
    )
    with pytest.raises(PersistenceError, match="numeric\\(38,18\\)"):
        await repository.persist_tick(excessive_precision)


def test_repository_rejects_nonpositive_command_timeout() -> None:
    with pytest.raises(ValueError, match="timeout"):
        PostgresMarketDataRepository(
            "postgresql://app:secret@db.example/db?sslmode=require",
            command_timeout_seconds=0,
        )


@pytest.mark.asyncio
async def test_repository_connect_is_idempotent(monkeypatch) -> None:
    import app.services.postgres_market_data as module

    repository = PostgresMarketDataRepository(
        "postgresql://app:secret@db.example/db?sslmode=require"
    )
    pool = FakePool()
    repository._pool = pool

    async def unexpected_create_pool(**kwargs):
        raise AssertionError("connect must not create a second pool")

    monkeypatch.setattr(module.asyncpg, "create_pool", unexpected_create_pool)
    await repository.connect()
    assert repository._pool is pool


@pytest.mark.asyncio
async def test_repository_health_check_failure_returns_false() -> None:
    class BrokenPool(FakePool):
        async def fetchval(self, query: str):
            raise OSError("database offline")

    repository = PostgresMarketDataRepository(
        "postgresql://app:secret@db.example/db?sslmode=require"
    )
    repository._pool = BrokenPool()
    assert await repository.health_check() is False


@pytest.mark.asyncio
async def test_repository_closes_cleanly_without_open_pool() -> None:
    repository = PostgresMarketDataRepository(
        "postgresql://app:secret@db.example/db?sslmode=require"
    )
    await repository.close()
    assert await repository.health_check() is False


@pytest.mark.asyncio
async def test_repository_requires_connection_before_tick_write() -> None:
    repository = PostgresMarketDataRepository(
        "postgresql://app:secret@db.example/db?sslmode=require"
    )
    with pytest.raises(PersistenceError, match="not connected"):
        await repository.persist_tick(make_tick())


@pytest.mark.asyncio
async def test_repository_closes_pool_when_initial_health_check_fails(monkeypatch) -> None:
    import app.services.postgres_market_data as module

    class BrokenPool(FakePool):
        async def fetchval(self, query: str):
            raise OSError("database health check failed")

    pool = BrokenPool()

    async def fake_create_pool(**kwargs):
        return pool

    monkeypatch.setattr(module.asyncpg, "create_pool", fake_create_pool)
    repository = PostgresMarketDataRepository(
        "postgresql://app:secret@db.example/db?sslmode=require"
    )
    with pytest.raises(PersistenceError, match="connection failed"):
        await repository.connect()
    assert pool.closed is True


@pytest.mark.asyncio
async def test_repository_wraps_instrument_upsert_failure() -> None:
    class BrokenConnection(FakeConnection):
        async def fetchval(self, query: str, *args: object):
            if "market_data_sources" in query:
                raise RuntimeError("database write failed")
            return await super().fetchval(query, *args)

    repository = PostgresMarketDataRepository(
        "postgresql://app:secret@db.example/db?sslmode=require"
    )
    repository._pool = FakePool(BrokenConnection())
    with pytest.raises(PersistenceError, match="metadata could not be persisted"):
        await repository.upsert_instruments((make_instrument(),))


@pytest.mark.asyncio
async def test_checkpoint_sequence_is_monotonic_for_equal_event_timestamps() -> None:
    connection = FakeConnection()
    repository = PostgresMarketDataRepository(
        "postgresql://app:secret@db.example/db?sslmode=require"
    )
    repository._pool = FakePool(connection)
    await repository.upsert_instruments((make_instrument(),))
    assert await repository.persist_tick(make_tick()) is True

    checkpoint_sql = connection.execute_calls[-1][0]
    assert "EXCLUDED.last_provider_event_at >" in checkpoint_sql
    assert "EXCLUDED.last_provider_event_at =" in checkpoint_sql
    assert "GREATEST(" in checkpoint_sql
    assert "ingestion_checkpoints.last_provider_sequence" in checkpoint_sql

@pytest.mark.asyncio
async def test_repository_persists_data_quality_event_as_jsonb() -> None:
    import json

    connection = FakeConnection()
    repository = PostgresMarketDataRepository(
        "postgresql://app:secret@db.example/db?sslmode=require"
    )
    repository._pool = FakePool(connection)
    await repository.upsert_instruments((make_instrument(),))
    details = {
        "symbol": "1HZ100V",
        "reason": "provider_timestamp_regression",
    }

    await repository.persist_quality_event(
        make_tick(),
        event_type="out_of_order_tick",
        severity="warning",
        details=details,
    )

    query, args = connection.execute_calls[-1]
    assert "INSERT INTO data_quality_events" in query
    assert args[:4] == (7, 11, "out_of_order_tick", "warning")
    assert json.loads(args[-1]) == details


@pytest.mark.asyncio
async def test_repository_wraps_data_quality_event_write_failure() -> None:
    connection = FakeConnection(fail_write=True)
    repository = PostgresMarketDataRepository(
        "postgresql://app:secret@db.example/db?sslmode=require"
    )
    repository._pool = FakePool(connection)
    await repository.upsert_instruments((make_instrument(),))

    with pytest.raises(PersistenceError, match="could not be durably persisted"):
        await repository.persist_quality_event(
            make_tick(),
            event_type="out_of_order_tick",
            severity="warning",
            details={"reason": "provider_timestamp_regression"},
        )


@pytest.mark.asyncio
async def test_repository_rejects_oversized_quality_event_details() -> None:
    repository = PostgresMarketDataRepository(
        "postgresql://app:secret@db.example/db?sslmode=require"
    )
    repository._pool = FakePool()
    await repository.upsert_instruments((make_instrument(),))

    with pytest.raises(PersistenceError, match="size limit"):
        await repository.persist_quality_event(
            make_tick(),
            event_type="out_of_order_tick",
            severity="warning",
            details={"payload": "x" * 5000},
        )
