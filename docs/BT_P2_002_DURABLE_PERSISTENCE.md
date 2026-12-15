# BT-P2-002 — Durable market-data persistence

## Objective

Persist normalized provider-discovered instruments and configured live ticks in the dedicated BinaryTrader PostgreSQL database. This milestone remains market-data-only: it adds no account authorization, proposals, order commands, trading, or execution functionality.

## Architecture

- `PostgresMarketDataRepository` owns a small asynchronous `asyncpg` pool.
- The repository accepts only PostgreSQL URLs with TLS enabled and uses a certificate-verifying SSL context with hostname validation. It removes the Neon `channel_binding` URI option because TLS is configured through the driver's SSL context. Connection strings are never logged.
- Runtime connections use Neon's pooled endpoint. Migration and dump operations must use a direct endpoint.
- Pool defaults are one minimum and three maximum connections. The asyncpg prepared-statement cache is disabled for compatibility with Neon's PgBouncer transaction pooler.
- On startup, the API connects to PostgreSQL, discovers active instruments, and upserts provider and instrument metadata.
- Only symbols explicitly configured in `BT_MARKET_WATCH_SYMBOLS` are subscribed for persistence.
- Each accepted live tick and its ingestion checkpoint are committed in one database transaction.
- Tick fingerprints use provider sequence numbers when present. When no stable sequence exists, the fingerprint is NULL rather than risking false deduplication of legitimate same-price/same-second ticks.
- Provider event time and local receive time remain separate.
- Quotes are checked for finiteness and exact `numeric(38,18)` representability before insert; values are rejected rather than silently rounded.

## Configuration

Set these variables on the backend service only:

```dotenv
BT_MARKET_DATA_ENABLED=true
BT_MARKET_PERSISTENCE_ENABLED=true
BT_MARKET_WATCH_SYMBOLS=["1HZ100V"]
BT_DATABASE_URL=<Neon pooled connection string>
BT_DATABASE_POOL_MIN_SIZE=1
BT_DATABASE_POOL_MAX_SIZE=3
```

The URL must include `sslmode=require` (or stronger). The repository verifies the server certificate and hostname. Never expose `BT_DATABASE_URL` to the frontend or commit it to Git.

Persistence is opt-in. Enabling it without market data, a database URL, or at least one configured watch symbol fails settings validation. If the database cannot be reached at startup, the API fails startup rather than claiming durable ingestion is active. If a tick cannot be persisted, the affected watcher stops and the feed is marked degraded.

## Database access

The runtime role is `binarytrader_app`, scoped to the `binarytrader` database and `public` schema. It can upsert source/instrument rows, insert/read ticks, and insert/update/read ingestion checkpoints. It has no DELETE privileges, no schema CREATE privilege, and no access to `schema_migrations` or `data_quality_events`. Default privileges on future tables and sequences were also revoked, so later schema additions are not automatically exposed. It is not the database owner or an administrative Neon role. Keep the owner connection string out of Render.

## Operational boundaries

- P2-002 persists only configured live subscriptions; it does not backfill historical ticks.
- The existing history endpoint still requests provider history. Reading historical results from PostgreSQL is a separate follow-on.
- The API process currently owns ingestion. This is not yet an independent always-on worker.
- Render's free web service can sleep when idle. Therefore this setup does not guarantee continuous market capture when the dashboard/API is inactive.
- No automatic retention or deletion job is included. Monitor storage and network-transfer quotas before broadening the symbol list.
- If a database write fails, the watcher stops rather than silently continuing to discard ticks. Automated replay/backfill and richer gap-recovery workflows remain future work.

## Acceptance checks

- Repository tests cover TLS URL validation, pool lifecycle, instrument upserts, tick persistence, duplicate handling, and checkpoint writes.
- Service tests verify startup catalogue persistence, refresh persistence, live tick writes, and fail-closed behavior on persistence errors.
- PostgreSQL P2-001 migration is already applied to the dedicated Neon `main` branch.
- Database-level P2-001 tests verified all six tables, migration ledger, positive decimal persistence, rejection of zero and NaN quotes, provider-tick deduplication, and cross-provider quality-event FK enforcement.
- Render runtime activation and live tick persistence remain pending until the P2-002 PR passes review and is merged.


## Bounded scheduled ingestion (free-resource mode)

The API process is not treated as an always-on ingestion worker. A GitHub Actions workflow runs a five-minute public-data-only ingestion window every six hours. Each run is serialized, has an eight-minute hard job timeout, is restricted to the single instrument `1HZ100V`, and opens a one-connection Neon pool using the least-privilege `binarytrader_app` role. No Render environment or Neon configuration is changed by this workflow.

Before enabling the workflow, configure the repository Actions secret `BT_DATABASE_URL` with the existing pooled Neon runtime-role connection string. Do not use the Neon owner connection string. The workflow can also be invoked manually after the secret is configured. It fails closed if the configured symbol set differs from the single-symbol allowlist, the watch task stops early, or no valid tick arrives in the bounded window.

This mode intentionally captures intermittent samples, not continuous market history. It does not backfill the gaps between runs, and it does not implement retention/deletion. Monitor Neon storage growth; do not expand symbols or increase run frequency until a measured pilot justifies it.
