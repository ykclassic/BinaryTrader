# Phase 0 — Engineering Stabilization and Continuous-Ingestion Worker Design

- Repository: `ykclassic/BinaryTrader`
- Review date: 2026-12-27
- Last verified: 2026-12-27 UTC; PR #14 exact-head CI remains pending.
- Baseline `main`: `576f18ad319a92f8081a99761b43c6a31ab4f5e3`
- Scope: public market-data ingestion and persistence only
- Trading execution: disabled; no demo or live orders

## 1. Executive status

Phase 0 is an engineering-stabilization gate before further strategy or execution work. It addresses catalogue request amplification, provider subscription duplication, silent-feed recovery, durable quality-event recording, and the operating model for continuous ingestion.

PR #12 and PR #13 have passed checks on their latest inspected heads. PR #14's earlier tested head passed Backend CI and PostgreSQL 17 integration; its current rebased head requires a fresh run. All four PRs remain drafts. Phase 0 is not accepted until the current heads pass, production and browser checks are completed, and the release gates below are met.

No production migration, Render configuration change, paid service, broker credential, demo order, or live execution has been introduced by this work.

## 2. Verified current state

### Repository and release governance

- Default branch: `main`.
- Main commit at inspection: `576f18ad319a92f8081a99761b43c6a31ab4f5e3`.
- No open pull requests existed before this Phase 0 work.
- GitHub reported `main` as unprotected, with no required status checks. This is a release-governance gap.
- The GitHub integration available for this task can create branches and PRs but does not expose a branch-protection/ruleset mutation action. Protection therefore remains a GitHub repository-settings task.

Recommended `main` ruleset:
- Require pull requests; block direct pushes and force pushes.
- Require Backend CI and Frontend CI to pass.
- Require at least one independent approval for production-affecting changes.
- Require conversations to be resolved before merge.
- Keep production deployments and database migrations behind explicit approval.

### Render API and ingestion

The Render service is a Free web service named `binarytrader-api`. Its environment-key inventory confirms:
- `BT_MARKET_DATA_ENABLED`
- `BT_MARKET_PERSISTENCE_ENABLED`
- `BT_MARKET_WATCH_SYMBOLS`
- `BT_DATABASE_URL`

The API application lifespan starts the Deriv adapter, discovers instruments, and starts configured watch tasks in the same process. This is an API-process worker, not a separate background-worker service.

The service has no configured health-check path and Render auto-deploy is enabled for commits to `main`. The Render log and metric queries returned no records for the inspected 24-hour window, so current runtime health cannot be independently confirmed. Direct HTTP verification of the public readiness and feed-status endpoints also remained unverified.

### Neon database

Read-only inspection of the Neon PostgreSQL 17 main branch returned:

| Object / metric | Observed value |
|---|---:|
| Market-data sources | 1 |
| Instruments | 95 |
| Persisted ticks | 16,024 |
| Ingestion checkpoints | 1 |
| Data-quality events | 0 |
| Latest tick received | 2026-12-27 06:03:36 UTC |

The existing `public.data_quality_events` table has provider and optional instrument references, severity validation, JSON-object validation, provider and local timestamps, and observation indexes. It was empty at inspection time. The production role `binarytrader_app` currently has no INSERT privilege on this table and no USAGE privilege on its identity sequence. PR #14 now includes a versioned insert-only permission migration; it is not applied to production.

### Scheduled ingestion

The current GitHub Actions workflow runs a bounded five-minute ingestion window every six hours and is restricted to the single instrument `1HZ100V`.

- Latest inspected run: succeeded.
- Accepted ticks: 300.
- Newly inserted ticks: 299.
- Reconnects: 0.
- Final tick age: 0.887 seconds.
- An earlier run failed because the final tick was stale by 91.97 seconds.

The earlier failure exposed a code gap: the watch loop reconnected when the iterator raised, but did not independently time out when a connected stream stopped delivering ticks.

## 3. Phase 0 implementation PRs

| PR | Scope | Status at this snapshot |
|---|---|---|
| [#12](https://github.com/ykclassic/BinaryTrader/pull/12) | Remove forced provider catalogue refresh; share upstream Deriv subscriptions; configurable catalogue TTL; cancellation-safe subscribe cleanup | Latest head `619e503ccce107bb5e3334121986a3143ef257ec`: Backend CI 153 passed, 91.39% coverage; Ruff/Mypy and frontend lint/typecheck/build passed |
| [#13](https://github.com/ykclassic/BinaryTrader/pull/13) | Silent-feed watchdog, safe JSON diagnostics and dependency-health endpoint | Latest head `a33413614978020472f1d66ef32b98b71fa81bbd`: Backend CI 157 passed, 90.44% coverage; Ruff/Mypy/Pytest passed |
| [#14](https://github.com/ykclassic/BinaryTrader/pull/14) | Runtime quality-event persistence, insert-only migration and PostgreSQL integration tests | Earlier head `e09a30a8256b1f0f5b0c58bdb7b829d9fd89edf3` passed Backend CI (162 passed, 2 skipped, 90.11%) and PostgreSQL 17 integration. Rebased head `b4fa673af05984db0fca6e5165403654b76e8d97` passed PostgreSQL 17 integration but failed Ruff because the merged quality-event test lacked a `timedelta` import. That import was corrected in current head `0440a762a78e86e8a3a3328db10f896e638f1aaf`; no CI run is currently recorded for that exact head. |
| [#15](https://github.com/ykclassic/BinaryTrader/pull/15) | Phase 0 evidence report and Phase 1 implementation plan | Documentation-only draft |

The PRs are intentionally unmerged. A green check on an earlier head does not validate a later commit. PR #14's current head must be revalidated after its rebase. No independent human review approval is recorded. The repository currently reports `main` as unprotected with no enabled branch-protection rules or required checks.

## 4. Continuous-ingestion worker design

### Current limitation

Render documents that Free web services spin down after 15 minutes without inbound traffic and typically take about one minute to start again. Render also states that Background Workers are not available on the Free compute plan.

Consequently:
- The current API-lifespan feed can run continuously only while the Free web service remains active.
- An idle period can terminate the in-process feed.
- The six-hour GitHub Actions schedule is a bounded fallback, not a continuous stream.
- Neither arrangement supports a claim of guaranteed 24/7 ingestion.

References:
- Render Free instance limitations: https://render.com/docs/free
- Render service sleep and background-worker availability: https://render.com/articles/do-render-apps-sleep-or-have-cold-starts
- Render compute pricing: https://render.com/pricing

### Target production topology

Separate the API and ingestion worker so the API can restart or scale independently of the market-data connection.

```text
Deriv public WebSocket
        |
        v
Dedicated Market-Data Worker
  - one shared provider connection
  - one upstream subscription per symbol
  - bounded per-symbol queues
  - timestamp/freshness validation
  - stale-stream watchdog and jittered reconnect
  - one durable writer
        |
        v
Neon PostgreSQL
  - market_data_sources
  - market_instruments
  - market_ticks
  - ingestion_checkpoints
  - data_quality_events
        |
        v
FastAPI Read API  --->  Next.js Dashboard
```

Worker responsibilities:
1. Start with an explicit allowlist of instruments; do not automatically subscribe to all 95 instruments.
2. Establish one public Deriv connection and share each symbol subscription across local consumers.
3. Validate normalized ticks and preserve provider-event and local-receive timestamps separately.
4. Reconnect if the feed is silent beyond the configured threshold, even when the WebSocket itself remains open.
5. Persist accepted ticks idempotently and advance the checkpoint transactionally.
6. Persist bounded data-quality events for rejected data; deduplicate repeated detections during one continuous anomaly episode.
7. Bound queue size, database pool size, retries, reconnect backoff and shutdown time.
8. Expose worker heartbeat, last valid tick, reconnect count, queue saturation, accepted/inserted counts and database-write failures.
9. On SIGTERM, stop accepting new work, cancel subscriptions, finish bounded persistence, close the WebSocket and database pool.
10. Prevent duplicate workers with a database-backed lease or advisory lock before allowing more than one instance.

The API process should read persisted state and expose health; it should not be responsible for keeping the ingestion worker alive.

### Zero-budget operating mode

Until a paid worker is explicitly approved:
- Keep the existing single-symbol, five-minute scheduled ingestion job as a bounded data-collection fallback.
- Do not describe this as continuous ingestion.
- Do not increase schedule frequency until included GitHub Actions usage and database growth are measured.
- Keep the Render API on its current plan; do not add a paid worker, upgrade compute, or create another service.
- Keep the public-data-only boundary and execution disabled.

### Cost gate

Render's current documentation lists no Free Background Worker tier and shows paid compute beginning at approximately $7/month for the smallest 0.5 CPU / 512 MB service. This is a planning reference, not authorization to incur the cost. Confirm the current worker-specific price and any workspace usage charges before provisioning.

## 5. Storage and performance controls

The current database has 16,024 tick rows. Before widening the watchlist:
- Measure row and index growth per instrument over a representative 24-hour run.
- Confirm whether provider sequence identifiers are consistently available. The current fingerprint only deduplicates when a provider sequence exists; identical quote/time pairs without a stable ID are not automatically discarded.
- Define retention, partitioning and export/backup policy from measured storage growth.
- Keep the worker's pool small and avoid one database connection per instrument.
- Batch writes only after measuring latency and defining a bounded flush interval; do not trade away durable checkpoint semantics.
- Add explicit gap detection and recovery/backfill rules before relying on the archive for research or backtesting.

## 6. Phase 0 acceptance gates

Phase 0 is complete only when all of the following are evidenced:

1. PR #12, #13 and #14 pass Backend CI on their final exact heads; PR #12 also passes Frontend CI and its preview build.
2. The same-symbol concurrency regression proves one upstream subscription, tick fan-out to all local consumers, and unsubscribe only after the last consumer exits.
3. Ordinary dashboard polling reads cached instruments; provider discovery refreshes no more frequently than the configured TTL unless an explicit refresh is requested.
4. A silent-stream regression proves the worker exits the stalled subscription and attempts bounded reconnection.
5. Scheduled-ingestion diagnostics expose safe structured counts and failure categories without credentials or raw sensitive payloads.
6. Out-of-order tick events persist to `data_quality_events`, rejected ticks are not counted as valid, repeated events during one anomaly episode do not flood the table, and persistence failure degrades/stops the feed.
7. PostgreSQL contract tests validate foreign keys, JSONB payload constraints, event timestamps and transaction failure behavior on a disposable test database.
8. The dashboard preview is manually verified against the deployed API; a ready Vercel build alone is not browser acceptance.
9. The `main` branch protection gap is closed before production-affecting merges.
10. A 24-hour bounded soak test records uptime, tick freshness, reconnects, gaps, database writes and resource usage before any continuous-worker budget decision.

## 7. Phase 1 implementation preparation

The detailed Phase 1 implementation sequence and acceptance test matrix are in [Phase 1 — Market Data Infrastructure and Historical Data Foundation](PHASE_1_MARKET_DATA_FOUNDATION_PLAN.md).

After Phase 0 acceptance, prepare the next implementation phase in this order:

1. Confirm the one-symbol pilot and any expansion criteria.
2. Define worker lease and restart semantics.
3. Add a disposable PostgreSQL integration-test target to CI.
4. Define retention and gap-recovery policy from measured storage growth.
5. Establish health-check and operational alert thresholds.
6. Run a 24-hour soak on an approved environment.
7. Review the evidence and only then request approval for any paid always-on worker.

No strategy execution, demo orders, broker authentication or live trading is part of this phase.

## 8. Explicit non-claims

- A ready Vercel preview does not prove browser-level application acceptance.
- Empty Render metrics/log queries do not prove service health.
- A successful five-minute scheduled ingestion run does not prove 24/7 availability.
- The existing Phase 1 acceptance report does not validate the new Phase 0 changes.
- No profitability, strategy performance or trade-execution readiness claim is made.


## 9. Latest audit update — 2026-12-27

### Verified production state

- Vercel production remains on main commit `576f18ad319a92f8081a99761b43c6a31ab4f5e3`; no Phase 0 production deployment was initiated.
- Render remains a Free web service on the same main commit. Auto-deploy is enabled, and the Render health-check path is empty.
- Render environment variable names for market data and persistence are present; secret values were not retrieved.
- Render returned no logs or metrics for the inspected 24-hour window. Public HTTP checks could not be completed from the inspection environment.
- Neon main reports 1 source, 95 instruments, 16,024 ticks, 1 checkpoint, 0 quality events and an approximately 11 MB database. Latest persisted receipt is 2026-12-27 06:03:36 UTC.
- The scheduled capture remains five minutes every six hours for `1HZ100V`. This is approximately 1.39% time coverage, not continuous history.

### Additional implementation corrections

- PR #14's current head is `0440a762a78e86e8a3a3328db10f896e638f1aaf`; its last Backend CI run was on the preceding head and did not pass Ruff. The import correction is committed, but exact-head CI remains unverified.

- PR #12 adds `BT_MARKET_CATALOGUE_REFRESH_SECONDS` (default 300 seconds) and passes it into the market-data service. Normal frontend polling no longer forces provider discovery.
- PR #12 reconciles cancellation during an in-flight Deriv subscribe acknowledgement; ambiguous upstream state causes a socket reset rather than an untracked subscription.
- PR #13 adds `GET /api/v1/health/dependencies`. Process readiness remains distinct from database, provider, freshness, worker and external scheduled-job visibility.
- PR #14 adds `0002_quality_event_runtime_insert.sql`, granting only INSERT and identity-sequence USAGE to `binarytrader_app`. It also adds disposable PostgreSQL 17 tests for role permissions, quality-event writes, tick deduplication and tick/checkpoint rollback atomicity.

### Remaining Phase 0 gates

1. Fresh Backend CI and PostgreSQL integration checks on PR #14's current head `0440a762a78e86e8a3a3328db10f896e638f1aaf`.
2. Additional branch coverage for adapter and dependency-health failure paths.
3. Browser verification of the preview and multi-consumer SSE/reconnect behavior.
4. Explicit authorization before applying the quality-event permission migration to production.
5. Operational health verification and a bounded 24-hour one-symbol soak.
6. Enable main-branch protection and required checks before production-affecting merges.

**Phase 0 remains IN PROGRESS.** No production migration, deployment, paid infrastructure, broker account authorization or trading execution has been performed.
