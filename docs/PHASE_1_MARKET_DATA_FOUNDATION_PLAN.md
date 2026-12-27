# Phase 1 — Market Data Infrastructure and Historical Data Foundation

**Status:** PLANNED — gated by Phase 0 acceptance  
**Initial pilot:** Deriv public data, one symbol (`1HZ100V`)  
**Operating constraint:** no paid worker or data service without owner authorization

## 1. Objective and boundaries

Build a reliable, provider-neutral market-data foundation that supplies verified live observations and explicitly labelled historical data to later intelligence modules.

Phase 1 covers ingestion, instrument registry, durable history, candle aggregation, data-quality persistence and measurable coverage. It does not include indicators, strategies, signals, backtesting, paper trading or broker execution.

The current scheduled capture is five minutes every six hours. That is approximately 1.39% time coverage, assuming every run completes; it is not a continuous archive. Existing tick rows must not be presented as complete history.

## 2. Target architecture

### 2.1 Dedicated ingestion worker

Implement a worker separate from the FastAPI web process.

- Maintain the provider connection and configured subscriptions.
- Start with the single-symbol `1HZ100V` pilot.
- Reconnect with bounded jittered backoff and detect connected-but-silent streams.
- Restore subscriptions after reconnect.
- Use bounded per-symbol queues and bounded database batches.
- Apply backpressure when database writes fall behind.
- Persist ticks and checkpoints in the same transaction.
- Shut down gracefully and resume from persisted checkpoints.
- Expose worker heartbeat, last tick time, reconnect count, queue depth and write latency.
- Prevent duplicate workers through a database-backed lease or advisory lock.

The worker must not depend on browser sessions or SSE client lifetimes. SSE clients consume the API's normalized feed; they do not own ingestion.

### 2.2 Instrument registry

Persist provider-discovered instrument metadata: provider and provider identifier, normalized symbol, display name, market category, instrument type, quote currency and precision where supplied, availability, verified contract capabilities, discovery time and last-verification time.

Never hardcode availability or infer contract capabilities from another instrument.

### 2.3 Historical market-data service

Build PostgreSQL-backed tick and candle query services with instrument/provider filters, UTC time bounds, pagination, bounded page sizes, quality metadata, coverage start/end and missing-interval indications.

Clearly distinguish provider-history responses from data archived in PostgreSQL. If a requested range is incomplete, return explicit coverage metadata; never imply that partial history is complete.

### 2.4 Candle aggregation

Implement deterministic OHLC aggregation for intervals supported by source resolution:

- 1 second (only where tick resolution supports it)
- 5 seconds, 15 seconds, 30 seconds
- 1 minute, 5 minutes, 15 minutes, 30 minutes
- 1 hour, 4 hours, 1 day

Requirements: stable UTC boundaries, deterministic OHLC ordering, duplicate protection, late/out-of-order handling, explicit incomplete-candle state and consistent historical/live calculations. Do not present a candle as complete when required observations are missing.

### 2.5 Data-quality engine

Extend detection and persistence to cover stale observations, missing intervals, duplicates, out-of-order ticks, invalid prices, malformed messages, timestamp anomalies, provider disconnections, missing candle intervals and incomplete historical coverage.

Each event must preserve provider/instrument references, type, severity, first/last occurrence, relevant timestamps, diagnostic metadata and resolution state. Schema changes must be versioned and tested.

## 3. Implementation sequence

| Step | Workstream | Deliverable |
|---|---|---|
| 0 | Phase 0 acceptance | Stable catalogue, subscriptions, health, persistence and release gates |
| 1 | Worker foundation | Separate worker entry point, configuration, lifecycle and heartbeat |
| 2 | Coordination | Singleton lease/advisory lock and crash-safe lease expiry |
| 3 | Continuous ingestion | Bounded queues, batching, backpressure, reconnect and checkpoint recovery |
| 4 | Instrument registry | Provider-discovered catalogue and verified capability metadata |
| 5 | Historical query API | Indexed tick queries, pagination and coverage reporting |
| 6 | Candle engine | Deterministic OHLC aggregation and completeness metadata |
| 7 | Quality engine | Runtime event persistence, resolution lifecycle and gap detection |
| 8 | Operational validation | One-symbol soak, storage measurements and recovery evidence |

Do not expand to multiple symbols until the one-symbol worker meets the reliability and resource gates.

## 4. Required acceptance tests

### Database and migrations
- Apply all migrations to disposable PostgreSQL 17.
- Verify migration ordering and safe reapplication.
- Verify the runtime role can perform only required operations.
- Verify quality-event INSERT works with INSERT plus identity-sequence USAGE while SELECT, UPDATE and DELETE remain denied.
- Verify exact Decimal round trips and invalid-value rejection.
- Verify provider-sequence/fingerprint deduplication.
- Verify sequence-less observations are not falsely deduplicated.
- Verify checkpoint sequence/timestamp monotonicity.
- Force checkpoint persistence failure and prove the tick insert rolls back.
- Verify foreign-key and source/instrument consistency.

### Worker and provider
- One upstream subscription per symbol per worker process.
- Multiple consumers receive each accepted tick once.
- Last-consumer cleanup unsubscribes upstream.
- Cancellation during subscribe acknowledgement is reconciled.
- Provider close, network failure and silent feed trigger bounded reconnect.
- Subscriptions are restored after reconnect.
- Queue limits remain bounded under slow writes.
- Backpressure does not silently drop accepted ticks.
- Shutdown closes tasks, socket and database pool.
- Restart resumes from checkpoint.
- Concurrent worker startup cannot create two active ingestion owners.

### Historical API
- UTC boundary behavior is documented and tested.
- Time filters return only matching observations.
- Pagination is stable and bounded.
- Provider history is not confused with archived history.
- Incomplete ranges return coverage metadata.
- Representative queries use intended indexes.
- Empty history and unavailable instruments are explicit.

### Candle aggregation
- OHLC values match independently calculated fixtures.
- UTC boundaries are deterministic.
- Duplicates do not distort OHLC.
- Late ticks follow a documented correction policy.
- Missing intervals are labelled.
- Open candles are not presented as complete.
- Historical rebuild and live aggregation agree for the same ordered input.

### Data quality
- Required anomaly classes map to typed events.
- Severity and timestamps are correct.
- Continuous episodes do not create unbounded duplicate events.
- Resolved events retain original evidence and resolution time.
- Failed event persistence degrades the feed and is operationally visible.
- Invalid/stale data cannot silently enter candle or intelligence services.

### Operational and performance
- Complete a one-symbol 24-hour soak.
- Record received, accepted, inserted, duplicate and rejected counts.
- Record reconnect count/duration, stale intervals and recovery time.
- Record queue high-water mark, backpressure, DB latency and pool saturation.
- Measure Neon storage and compute from actual telemetry.
- Restart the worker during ingestion and verify recovery.
- Confirm no unbounded memory growth.

## 5. Release gates

Phase 1 is accepted only when all relevant CI and PostgreSQL integration checks pass; the one-symbol worker runs continuously in an approved environment; tick/checkpoint transactions are consistent; historical coverage is measurable; candles are deterministic and quality-labelled; quality events use least-privilege access; worker/feed/database health is observable; a 24-hour soak completes; and retention plus backup/restore are documented and tested.

No paid infrastructure or production migration may be introduced without required authorization.

## 6. Explicit exclusions

- No live trading, proposals, purchases, cancellations or broker credentials.
- No strategy or signal profitability claims.
- No synthetic or guessed market data.
- No multi-symbol expansion before pilot acceptance.
- No paid worker, Redis, TimescaleDB or paid provider without owner authorization.
- No destructive production migration or unapproved deployment.
