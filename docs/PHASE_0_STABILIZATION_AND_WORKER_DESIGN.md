# Phase 0 — Engineering Stabilization and Continuous-Ingestion Worker Design

- Repository: `ykclassic/BinaryTrader`
- Audit date: 2026-12-27
- Evidence refresh: 2026-12-27 09:49 UTC
- Production main commit: `576f18ad319a92f8081a99761b43c6a31ab4f5e3`
- Scope: public market-data ingestion and persistence only
- Trading execution: disabled; no demo or live orders

## 1. Executive status

**Phase 0 remains IN PROGRESS and is not cleared for continuous ingestion.**

The PR #15 Vercel preview build is verified READY on its inspected head. PR #14's exact head has passing Backend CI and PostgreSQL 17 integration checks. The PR #15 diff against PR #14's current head contains only README and two documentation files; it does not omit the PR #14 implementation.

Production evidence has improved: Render is live, its current logs show HTTP 200 responses for readiness, instrument catalogue, feed-status and SSE routes, and Neon shows active tick persistence with the checkpoint matching the latest tick. However, the deployed backend is still the pre-Phase-0 main commit. The new dependency-health and quality-event runtime changes have not been deployed or validated in production.

The remaining blockers are:
- Browser-level preview and dashboard interaction verification.
- Main-branch protection and required checks.
- Applying the PR #14 least-privilege quality-event migration to production, which requires explicit owner approval.
- A bounded 24-hour one-symbol soak with operational metrics.
- Merging the Phase 0 implementation PRs, which has not been authorized.

No production migration, Phase 0 production deployment, paid service, broker credential, demo order or live execution has been introduced by this audit.

## 2. Repository and PR evidence

Default branch is `main`, currently at `576f18ad319a92f8081a99761b43c6a31ab4f5e3`. The branch is unprotected; no required status checks or review rules were found. The connected GitHub integration does not expose a branch-protection/ruleset mutation action, so this must be configured in repository settings.

| PR | Scope | Latest inspected evidence |
|---|---|---|
| [#12](https://github.com/ykclassic/BinaryTrader/pull/12) | Catalogue cache and shared Deriv subscriptions | Head `619e503ccce107bb5e3334121986a3143ef257ec`; Backend CI 153 passed, 91.39%; Ruff/Mypy and frontend lint/typecheck/build passed |
| [#13](https://github.com/ykclassic/BinaryTrader/pull/13) | Silent-feed watchdog, structured diagnostics and dependency health | Head `a33413614978020472f1d66ef32b98b71fa81bbd`; Backend CI 157 passed, 90.44%; Ruff/Mypy passed |
| [#14](https://github.com/ykclassic/BinaryTrader/pull/14) | Quality-event persistence, insert-only migration and PostgreSQL integration | Exact head `0440a762a78e86e8a3a3328db10f896e638f1aaf`; Backend CI 162 passed, 2 skipped, 90.11%; Ruff/Mypy passed; PostgreSQL 17 integration passed |
| [#15](https://github.com/ykclassic/BinaryTrader/pull/15) | Phase 0 evidence report and Phase 1 implementation plan | Head `aaa77adc61502515d52ed59ff1a3d36ffb735ff4`; documentation-only diff against PR #14 current head |

PR #15 is still an open draft. A commit comparison confirms its current head is eight commits ahead of PR #14's current head, with only three changed files in that comparison: README, this Phase 0 report and the Phase 1 plan. No GitHub Actions workflow runs were returned for the PR #15 head; the code-test evidence therefore remains the successful exact-head PR #14 runs, while PR #15 itself has a successful Vercel build.

No independent human review approval is recorded for PR #15.

## 3. PR #15 preview verification

Vercel deployment:
- Project: `binarytrader`
- Deployment: `dpl_4JkWT1xqHaurdW4QXCSsCTpbdHFw`
- Branch: `phase-0-worker-design-and-roadmap`
- Commit: `aaa77adc61502515d52ed59ff1a3d36ffb735ff4`
- State: `READY`
- Preview URL: https://binarytrader-o75gf6knx-tech-solut-hub.vercel.app

Build events confirm:
- Correct GitHub repository, branch and commit cloned.
- Next.js 15.5.29 detected.
- Optimized production build compiled successfully.
- Next.js lint and type validation completed.
- Static page generation completed (4/4).
- Deployment completed successfully.

**What this does not prove:** the preview was not manually exercised in an interactive browser during this audit. The browser context was unavailable and direct page retrieval did not succeed. Therefore the page's rendered state, API-connected dashboard behavior, multi-consumer SSE fan-out and reconnect UX remain unverified. A READY deployment is build/deployment evidence, not browser acceptance.

## 4. Production Render evidence

Render service:
- Service: `binarytrader-api`
- Plan: Free web service
- Region: Frankfurt
- URL: https://binarytrader-api.onrender.com
- State: live / not suspended
- Auto-deploy: enabled for `main`
- Health-check path: not configured
- Latest deployed commit: `576f18ad319a92f8081a99761b43c6a31ab4f5e3`

Recent application logs (2026-12-27 around 09:45–09:47 UTC) show HTTP 200 responses for:
- `GET /api/v1/health/ready`
- `GET /api/v1/market/instruments`
- `GET /api/v1/market/feed-status`
- `GET /api/v1/market/instruments/1HZ100V/stream`

No error or warning log records were returned for the inspected 09:30–09:47 UTC interval. Render CPU and memory metrics returned recent data; HTTP request and latency metrics were empty. These observations confirm the current process is serving requests, but they do not establish 24-hour reliability. The earlier scheduled run #32 did emit a generic `deriv_subscription_cleanup_failed` warning. The deployed `main` formatter serializes only HTTP request extras, while the Phase 0 branch adds an allowlist for provider diagnostics; those fields will become visible only after the Phase 0 backend code is merged and deployed.

The new `GET /api/v1/health/dependencies` route from PR #13 has not been observed in production logs and is not part of the currently deployed main commit. Database/provider/worker dependency health for the Phase 0 implementation is therefore **not production-verified**.

## 5. Neon database evidence

Neon project: `autumn-scene-13541998`; branch: `main`; database: `binarytrader`; PostgreSQL 17.

Read-only snapshot around 2026-12-27 09:48 UTC:
| Metric | Observed value |
|---|---:|
| Market-data sources | 1 |
| Instruments | 95 |
| Persisted ticks | 17,143 |
| Ingestion checkpoints | 1 |
| Data-quality events | 0 |
| Tick rows received in the preceding hour | 1,119 |

A subsequent read confirmed the latest tick and checkpoint match:
- Checkpoint provider-event timestamp: `2026-12-27T09:48:40Z`
- Checkpoint receipt timestamp: `2026-12-27T09:48:40.112Z`
- Latest tick provider-event timestamp: `2026-12-27T09:48:40Z`
- Latest tick receipt timestamp: `2026-12-27T09:48:40.112Z`
- Equality check: true

The schema migration ledger contains only `0001_bt_p2_001`. The PR #14 migration `0002_quality_event_runtime_insert.sql` has not been applied. The runtime role `binarytrader_app` currently has:
- `INSERT` on `data_quality_events`: false
- `USAGE` on `data_quality_events_id_seq`: false
- `SELECT` on `data_quality_events`: false

This is the intended least-privilege baseline before the insert-only migration. Do not apply the migration without explicit owner approval. The current zero quality-event count does not test the new production write path.

## 6. Scheduled ingestion and continuous-worker constraints

The existing GitHub Actions schedule is a bounded five-minute run every six hours, restricted to `1HZ100V`. Its theoretical time coverage is:

`5 minutes / 360 minutes × 100 = 1.3889%` (approximately 1.39%), assuming each scheduled run completes.

This schedule is not a continuous archive. Latest inspected scheduled run #32 completed successfully on 2026-12-27: 300 accepted ticks, 299 inserted ticks, zero reconnects, final tick age 0.887 seconds against a 3-second threshold. It still logged the generic unsubscribe-cleanup warning after the runner completed. Recent tick growth in Neon is evidence of active writes during the observation window, but it is not a substitute for a controlled 24-hour soak or proof of 24/7 availability.

Render is a Free web service and auto-deploys from main. The current API process also hosts in-process market-data tasks. This is not an independently managed background worker. The Phase 1 plan correctly targets a separate worker with a singleton lease/advisory lock, bounded queues, backpressure, transactional tick/checkpoint writes, graceful shutdown and observable heartbeat/freshness.

No paid worker, Redis, TimescaleDB, additional data provider or multi-symbol expansion is approved.

## 7. Phase 0 acceptance gates

| Gate | Current result | Evidence / blocker |
|---|---|---|
| PR #12 backend/frontend checks | PASS on inspected heads | Backend 153 passed; frontend lint/typecheck/build passed |
| PR #13 backend checks | PASS on inspected head | 157 passed |
| PR #14 backend and PostgreSQL integration | PASS on exact head | 162 passed, 2 skipped; PostgreSQL 17 integration passed |
| PR #15 Vercel preview build | PASS | Exact-head deployment READY; build/lint/type validation succeeded |
| PR #15 interactive browser verification | NOT VERIFIED | No interactive browser session available during this audit |
| Shared subscription and multi-consumer SSE behavior | TESTED IN CI, NOT LIVE-BROWSER-VERIFIED | Exact PR #12 regression tests passed; live dashboard interaction still pending |
| Silent-feed watchdog | TESTED IN CI, NOT PRODUCTION-VERIFIED | PR #13 tests passed; new code not deployed |
| Quality-event persistence and DB contract | TESTED ON DISPOSABLE POSTGRES, NOT IN PRODUCTION | Production migration unapplied; runtime grants remain absent |
| Production dependency-health endpoint | NOT VERIFIED | Current Render deployment predates PR #13 |
| Main branch protection | FAIL / OPEN GAP | Main remains unprotected; no branch-protection mutation tool available |
| 24-hour one-symbol soak | NOT RUN | Requires an approved bounded test window and operational evidence collection |
| Production migration / PR merges | AWAITING OWNER APPROVAL | No authorization to merge PR #12–#15 or apply migration |

Phase 0 is not accepted until the remaining gates are closed and evidenced. Do not start continuous ingestion or widen the symbol allowlist before then.

## 8. Recommended main-branch ruleset

Configure in GitHub repository settings:
- Require pull requests; block direct pushes and force pushes.
- Require Backend CI and Frontend CI.
- Require at least one independent approval for production-affecting changes.
- Require review conversations to be resolved.
- Keep production deployment and database migration approvals explicit.

The connected GitHub integration did not expose branch-protection/ruleset administration, so this setting has not been changed by this audit.

## 9. Phase 1 preparation

The implementation sequence and acceptance matrix are documented in [Phase 1 — Market Data Infrastructure and Historical Data Foundation](PHASE_1_MARKET_DATA_FOUNDATION_PLAN.md).

Phase 1 must begin with:
1. Confirm the single-symbol `1HZ100V` pilot and acceptance thresholds.
2. Define the separate worker lifecycle, lease/advisory lock and restart semantics.
3. Preserve disposable PostgreSQL integration tests in CI.
4. Define retention, export/backup and gap-recovery policy from measured storage growth.
5. Establish worker, provider, database and freshness alert thresholds.
6. Complete a 24-hour one-symbol soak and review the evidence.
7. Obtain explicit approval before provisioning any paid always-on worker.

No indicators, strategies, signals, backtesting, paper trading, broker authentication or live execution are included in this Phase 1 foundation.
