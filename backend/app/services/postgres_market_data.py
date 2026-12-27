"""Async PostgreSQL persistence for normalized market data."""
from __future__ import annotations

import hashlib
import json
import logging
import ssl
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import asyncpg  # type: ignore[import-untyped]

from app.domain.models import Instrument, Tick

logger = logging.getLogger(__name__)


class PersistenceError(RuntimeError):
    """Raised when durable market-data persistence cannot be guaranteed."""


def _secure_dsn(database_url: str) -> tuple[str, ssl.SSLContext]:
    """Validate a PostgreSQL DSN and require verified TLS without logging secrets."""
    parsed = urlsplit(database_url)
    if parsed.scheme not in {"postgres", "postgresql"} or not parsed.hostname:
        raise ValueError("BT_DATABASE_URL must be a valid PostgreSQL connection URL.")
    if not parsed.username or not parsed.password or not parsed.path.strip("/"):
        raise ValueError("BT_DATABASE_URL must include credentials and a database name.")

    params = parse_qsl(parsed.query, keep_blank_values=True)
    options = dict(params)
    sslmode = options.get("sslmode", "").lower()
    if sslmode not in {"require", "verify-ca", "verify-full"}:
        raise ValueError("PostgreSQL connections must require TLS.")
    # asyncpg configures TLS through its ssl argument. Neon adds channel_binding
    # to its URI; certificate-verified TLS is enforced by the SSL context below.
    remaining = [(key, value) for key, value in params if key not in {"sslmode", "channel_binding"}]
    dsn = urlunsplit(
        (parsed.scheme, parsed.netloc, parsed.path, urlencode(remaining), parsed.fragment)
    )
    context = ssl.create_default_context()
    context.check_hostname = True
    context.verify_mode = ssl.CERT_REQUIRED
    return dsn, context


class PostgresMarketDataRepository:
    """Own a small async pool and persist provider-neutral instruments and ticks."""

    def __init__(
        self,
        database_url: str,
        *,
        min_pool_size: int = 1,
        max_pool_size: int = 3,
        command_timeout_seconds: float = 10.0,
    ) -> None:
        if min_pool_size < 1 or max_pool_size < min_pool_size:
            raise ValueError("Database pool bounds are invalid.")
        if command_timeout_seconds <= 0:
            raise ValueError("Database command timeout must be positive.")
        self._dsn, self._ssl_context = _secure_dsn(database_url)
        self._min_pool_size = min_pool_size
        self._max_pool_size = max_pool_size
        self._command_timeout = command_timeout_seconds
        self._pool: asyncpg.Pool | None = None
        self._instrument_ids: dict[tuple[str, str], int] = {}
        self._source_ids: dict[str, int] = {}

    async def connect(self) -> None:
        """Open the pool and verify the database before feed ingestion starts."""
        if self._pool is not None:
            return
        pool: asyncpg.Pool | None = None
        try:
            pool = await asyncpg.create_pool(
                dsn=self._dsn,
                min_size=self._min_pool_size,
                max_size=self._max_pool_size,
                command_timeout=self._command_timeout,
                # Neon pooled endpoints use PgBouncer transaction pooling.
                # Disable asyncpg's prepared-statement cache for compatibility.
                statement_cache_size=0,
                ssl=self._ssl_context,
                server_settings={"application_name": "binarytrader-market-data"},
            )
            await pool.fetchval("SELECT 1")
        except Exception as exc:
            if pool is not None:
                await pool.close()
            logger.error(
                "market_data_database_connect_failed",
                extra={"error_type": type(exc).__name__},
            )
            raise PersistenceError("Market-data database connection failed.") from exc
        self._pool = pool

    async def close(self) -> None:
        """Close the pool and discard cached database identifiers."""
        pool, self._pool = self._pool, None
        self._instrument_ids.clear()
        self._source_ids.clear()
        if pool is not None:
            await pool.close()

    async def health_check(self) -> bool:
        pool = self._pool
        if pool is None:
            return False
        try:
            result: object = await pool.fetchval("SELECT 1")
            return result == 1
        except Exception as exc:
            logger.warning(
                "market_data_database_health_check_failed",
                extra={"error_type": type(exc).__name__},
            )
            return False

    async def upsert_instruments(self, instruments: tuple[Instrument, ...]) -> None:
        """Upsert provider and instrument metadata in one transaction."""
        pool = self._require_pool()
        new_ids: dict[tuple[str, str], int] = {}
        source_ids: dict[str, int] = {}
        try:
            async with pool.acquire() as connection:
                async with connection.transaction():
                    for instrument in instruments:
                        provider = instrument.provider.lower()
                        source_id = source_ids.get(provider)
                        if source_id is None:
                            source_id = await connection.fetchval(
                                """
                                INSERT INTO market_data_sources (provider_code, display_name)
                                VALUES ($1, $2)
                                ON CONFLICT (provider_code) DO UPDATE
                                SET display_name = EXCLUDED.display_name,
                                    updated_at = now()
                                RETURNING id
                                """,
                                provider,
                                instrument.provider,
                            )
                            source_ids[provider] = int(source_id)

                        instrument_id = await connection.fetchval(
                            """
                            INSERT INTO market_instruments (
                                source_id, provider_symbol, display_name,
                                market_category, quote_currency, is_active,
                                last_seen_at, updated_at
                            )
                            VALUES ($1, $2, $3, $4, $5, $6, now(), now())
                            ON CONFLICT (source_id, provider_symbol) DO UPDATE
                            SET display_name = EXCLUDED.display_name,
                                market_category = EXCLUDED.market_category,
                                quote_currency = EXCLUDED.quote_currency,
                                is_active = EXCLUDED.is_active,
                                last_seen_at = now(),
                                updated_at = now()
                            RETURNING id
                            """,
                            source_id,
                            instrument.symbol,
                            instrument.display_name,
                            instrument.market,
                            instrument.quote_currency,
                            instrument.is_active,
                        )
                        new_ids[(provider, instrument.symbol)] = int(instrument_id)
            self._instrument_ids.update(new_ids)
            self._source_ids.update(source_ids)
        except Exception as exc:
            logger.error(
                "market_data_instrument_persistence_failed",
                extra={"error_type": type(exc).__name__},
            )
            raise PersistenceError("Instrument metadata could not be persisted.") from exc

    async def persist_quality_event(
        self,
        tick: Tick,
        event_type: str,
        severity: str,
        details: dict[str, str],
    ) -> None:
        """Persist a normalized data-quality event against its provider/instrument."""
        pool = self._require_pool()
        if not event_type or len(event_type) > 64:
            raise PersistenceError("Data-quality event type is invalid.")
        if severity not in {"info", "warning", "error", "critical"}:
            raise PersistenceError("Data-quality event severity is invalid.")
        try:
            details_json = json.dumps(details, separators=(",", ":"), sort_keys=True)
        except (TypeError, ValueError) as exc:
            raise PersistenceError("Data-quality event details are invalid.") from exc
        if len(details_json.encode("utf-8")) > 4096:
            raise PersistenceError("Data-quality event details exceed the size limit.")

        provider = tick.provider.lower()
        source_id = self._source_ids.get(provider)
        if source_id is None:
            raise PersistenceError("Data-quality event references an unknown provider.")
        instrument_id = self._instrument_ids.get((provider, tick.symbol))

        try:
            async with pool.acquire() as connection:
                await connection.execute(
                    """
                    INSERT INTO data_quality_events (
                        source_id, instrument_id, event_type, severity,
                        provider_event_at, received_at, details
                    )
                    VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb)
                    """,
                    source_id,
                    instrument_id,
                    event_type,
                    severity,
                    tick.provider_timestamp,
                    tick.received_at,
                    details_json,
                )
        except Exception as exc:
            logger.error(
                "market_data_quality_event_persistence_failed",
                extra={
                    "symbol": tick.symbol,
                    "event_type": event_type,
                    "error_type": type(exc).__name__,
                },
            )
            raise PersistenceError(
                "Data-quality event could not be durably persisted."
            ) from exc

    async def persist_tick(self, tick: Tick) -> bool:
        """Insert one normalized tick idempotently and advance its durable cursor."""
        pool = self._require_pool()
        if not tick.quote.is_finite() or tick.quote <= 0:
            raise PersistenceError("Tick quote must be finite and positive.")
        _, quote_digits, quote_exponent = tick.quote.as_tuple()
        if not isinstance(quote_exponent, int):
            raise PersistenceError("Tick quote has an invalid decimal exponent.")
        significant_digits = list(quote_digits)
        while significant_digits and significant_digits[-1] == 0:
            significant_digits.pop()
            quote_exponent += 1
        integer_digits = max(len(significant_digits) + quote_exponent, 0)
        fractional_digits = max(-quote_exponent, 0)
        if integer_digits > 20 or fractional_digits > 18:
            raise PersistenceError("Tick quote exceeds PostgreSQL numeric(38,18) precision.")

        key = (tick.provider.lower(), tick.symbol)
        instrument_id = self._instrument_ids.get(key)
        if instrument_id is None:
            raise PersistenceError("Tick references an instrument not persisted at startup.")

        # Without a provider sequence or stable tick ID, identical quote/time
        # pairs may be legitimate separate ticks. Do not falsely deduplicate them.
        fingerprint: str | None = None
        if tick.sequence is not None:
            fingerprint_payload = "\0".join(
                (
                    key[0],
                    tick.symbol,
                    tick.provider_timestamp.isoformat(),
                    format(tick.quote, "f"),
                    str(tick.sequence),
                )
            )
            fingerprint = hashlib.sha256(fingerprint_payload.encode("utf-8")).hexdigest()

        try:
            async with pool.acquire() as connection:
                async with connection.transaction():
                    inserted_id = await connection.fetchval(
                        """
                        INSERT INTO market_ticks (
                            instrument_id, provider_event_at, received_at, quote,
                            provider_sequence, event_fingerprint
                        )
                        VALUES ($1, $2, $3, $4, $5, $6)
                        ON CONFLICT (instrument_id, event_fingerprint)
                            WHERE event_fingerprint IS NOT NULL
                        DO NOTHING
                        RETURNING id
                        """,
                        instrument_id,
                        tick.provider_timestamp,
                        tick.received_at,
                        tick.quote,
                        tick.sequence,
                        fingerprint,
                    )
                    await connection.execute(
                        """
                        INSERT INTO ingestion_checkpoints (
                            instrument_id, last_provider_event_at,
                            last_provider_sequence, last_received_at
                        )
                        VALUES ($1, $2, $3, $4)
                        ON CONFLICT (instrument_id) DO UPDATE
                        SET last_provider_event_at = GREATEST(
                                COALESCE(
                                    ingestion_checkpoints.last_provider_event_at,
                                    EXCLUDED.last_provider_event_at
                                ),
                                EXCLUDED.last_provider_event_at
                            ),
                            last_provider_sequence = CASE
                                WHEN ingestion_checkpoints.last_provider_event_at IS NULL
                                     OR EXCLUDED.last_provider_event_at >
                                        ingestion_checkpoints.last_provider_event_at
                                    THEN EXCLUDED.last_provider_sequence
                                WHEN EXCLUDED.last_provider_event_at =
                                     ingestion_checkpoints.last_provider_event_at
                                    THEN GREATEST(
                                        ingestion_checkpoints.last_provider_sequence,
                                        EXCLUDED.last_provider_sequence
                                    )
                                ELSE ingestion_checkpoints.last_provider_sequence
                            END,
                            last_received_at = GREATEST(
                                COALESCE(
                                    ingestion_checkpoints.last_received_at,
                                    EXCLUDED.last_received_at
                                ),
                                EXCLUDED.last_received_at
                            ),
                            updated_at = now()
                        """,
                        instrument_id,
                        tick.provider_timestamp,
                        tick.sequence,
                        tick.received_at,
                    )
            return inserted_id is not None
        except Exception as exc:
            logger.error(
                "market_tick_persistence_failed",
                extra={
                    "provider": tick.provider,
                    "symbol": tick.symbol,
                    "error_type": type(exc).__name__,
                },
            )
            raise PersistenceError("Market tick could not be durably persisted.") from exc

    def _require_pool(self) -> asyncpg.Pool:
        if self._pool is None:
            raise PersistenceError("Market-data database is not connected.")
        return self._pool
