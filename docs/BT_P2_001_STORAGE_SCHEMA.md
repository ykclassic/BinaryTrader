# BT-P2-001 — Historical market-data storage schema

- Status: Migration applied and tested on the dedicated BinaryTrader Neon PostgreSQL database (2026-11-30). The original P2-001 PR was schema-only; the database was provisioned afterward.
- Scope: schema design only. Runtime ingestion, ORM, migration runner, retention jobs and API persistence are later work packages.
- Compatibility target: PostgreSQL 14+.
- Migration: `backend/migrations/0001_historical_market_data.sql`.

## Infrastructure findings

The findings above describe the infrastructure at the time P2-001 was implemented: the FastAPI service was in-memory, Render hosted the API only, and no dedicated BinaryTrader database existed. Existing databases for other workloads were not reused.

The user subsequently selected Neon. A dedicated project named `BinaryTrader` was provisioned in `aws-eu-central-1` (Frankfurt), PostgreSQL 17, on the TechSolute Hub Free organization. Project ID: `autumn-scene-13541998`; default branch: `br-small-field-bg2jh7i9`; database: `binarytrader`. The branch logical-size limit is 1 GiB and the configured history-retention window is six hours. A manual snapshot named `BinaryTrader P2-001 schema applied - pre P2-002` was created after the migration.

A separate `binarytrader_app` runtime role was created and its grants narrowed: it has no DELETE privileges, no access to `schema_migrations` or `data_quality_events`, and no superuser, role-creation, database-creation, replication or RLS-bypass privileges. It can access only the tables/sequences required for P2-002 persistence.

## Data model

| Relation | Grain | Purpose |
|---|---|---|
| `market_data_sources` | One provider | Provider-neutral source identity |
| `market_instruments` | One provider symbol per source | Current and observed instrument metadata |
| `market_ticks` | One normalized tick observation | Durable quote history with two clocks |
| `ingestion_checkpoints` | One instrument ingestion cursor | Restartable ingestion progress |
| `data_quality_events` | One quality observation | Gap, duplicate, ordering and feed-quality evidence |
| `schema_migrations` | One applied migration version | Minimal migration ledger |

## Correctness decisions

1. `provider_event_at` and `received_at` are separate UTC-aware PostgreSQL `timestamptz` columns. Never overwrite provider event time with local receive time.
2. Quotes use `numeric(38,18)`, not binary floating point.
3. Provider tick IDs are unique per instrument when present. The current P2-002 writer uses a SHA-256 fingerprint only when a provider sequence is available. When no stable sequence or tick ID exists, it leaves the fingerprint NULL to avoid falsely collapsing legitimate same-price/same-second observations.
4. Provider sequence is nullable because not every source supplies one.
5. Unknown currency, precision and market category remain NULL; no inferred defaults.
6. Foreign keys use RESTRICT to prevent deleting referenced provenance or instruments.
7. Provider-specific payload is retained as object-valued JSONB, separate from normalized columns.
8. Quality events now enforce provider consistency: when `instrument_id` is present, the composite foreign key requires its `source_id` to match the instrument's provider. A NULL instrument remains valid for provider-wide events.
9. Quality state is explicit and constrained to known values; raw anomalies should additionally be recorded in `data_quality_events`.

## Index and scale considerations

- Instrument + event-time descending supports bounded per-instrument history reads.
- Partial unique indexes keep optional provider IDs/fingerprints idempotent without preventing multiple observations that lack them.
- Received-time index supports operational ingestion windows.
- Quality event indexes support recent global and per-instrument diagnostics.
- No TimescaleDB extension, partitioning, trigger, or scheduled retention policy is assumed. At the current free-tier scale, begin with native PostgreSQL and measure table growth. Add time partitioning only after measured volume and a tested retention policy justify the operational overhead.

## Migration application policy

- The migration has been applied to the dedicated Neon `binarytrader` database on the default `main` branch.
- Migration testing was performed first on an isolated temporary Neon branch; the temporary branch was deleted after the test and the migration was then applied to `main`.
- The database is PostgreSQL 17.12 and the migration uses native PostgreSQL features only.
- A manual Neon snapshot exists after the migration. Neon branch history is configured for six-hour point-in-time recovery.
- Runtime connections use the pooled Neon endpoint with `sslmode=require`; the P2-002 asyncpg repository enforces certificate and hostname verification. Direct endpoints remain required for migration and dump workflows.
- The Render service must receive only the restricted `binarytrader_app` URL as a server-side secret. Never expose it as a `NEXT_PUBLIC_*` variable or commit it.
- The migration remains versioned in the repository and is not auto-executed by Render.

## Explicitly out of scope

No live DB provisioning, credentials, application DB connection, ORM, ingestion worker, historical backfill, retention deletion, public API persistence, trading account data or execution tables are introduced by P2-001.

## Follow-on acceptance tests

The persistence implementation must test:
- migration applies cleanly to an empty supported PostgreSQL database;
- rerunning migration is safe;
- duplicate provider IDs and fingerprints are rejected deterministically;
- equal quotes at different event times remain valid distinct ticks;
- event and receive timestamps round-trip independently in UTC;
- unknown optional metadata remains NULL;
- historical queries use bounded indexed scans;
- FK RESTRICT behavior preserves provenance;
- a quality event cannot pair an instrument with a different provider source;
- provider-wide quality events with a NULL instrument remain valid;
- concurrent checkpoint updates cannot move ingestion progress backwards.


## Database execution evidence (2026-11-30)

Verified on the isolated migration branch before applying to the default branch:

- All six expected tables were created and the `schema_migrations` ledger recorded `0001_bt_p2_001`.
- A positive decimal quote with 18 fractional digits inserted and round-tripped without floating-point conversion.
- Zero and `NaN` quotes were rejected by the finite-positive quote constraint.
- A duplicate provider tick ID for the same instrument was rejected by its unique index.
- A quality event that paired an instrument with a different provider source was rejected by the composite foreign key.
- The migration was then applied to the dedicated default branch; all six tables and the migration ledger row were verified there.

Not yet independently exercised: rerunning the migration, duplicate fingerprint behavior, timestamp round-trip assertions, bounded historical query plans, FK delete-restrict behavior, provider-wide NULL-instrument quality events, and concurrent checkpoint monotonicity.
