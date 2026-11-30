# BT-P2-001 — Historical market-data storage schema

- Status: Implemented as a versioned PostgreSQL DDL migration; database not provisioned or modified.
- Scope: schema design only. Runtime ingestion, ORM, migration runner, retention jobs and API persistence are later work packages.
- Compatibility target: PostgreSQL 14+.
- Migration: `backend/migrations/0001_historical_market_data.sql`.

## Infrastructure findings

The current FastAPI service keeps market-data state in process memory. The repository has no database URL setting, ORM, migration framework or persistence package. Render currently hosts the API only. No Supabase project was identified as a dedicated BinaryTrader database. Existing projects belong to other workloads and are not implicitly reusable.

Therefore this milestone deliberately does not provision, connect to, or modify any database. The migration is an explicit artifact awaiting an approved target.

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
3. Provider tick IDs are unique per instrument when present. A SHA-256 event fingerprint provides an optional idempotency key when the provider does not issue stable IDs. The ingestion layer must calculate canonical fingerprints consistently.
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

- Apply only to a newly approved, dedicated BinaryTrader PostgreSQL database.
- Verify target project/service identity, region, plan, backup/export capability and connection mode before applying.
- Use a restricted server-side connection string; never expose it as a `NEXT_PUBLIC_*` variable or commit it.
- Apply through a migration runner or controlled `psql` session in a later persistence milestone. This migration file is not auto-executed by the current Render service.
- Take and verify a backup before any later destructive migration.
- The migration is transactional. PostgreSQL DDL here does not require optional extensions.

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
