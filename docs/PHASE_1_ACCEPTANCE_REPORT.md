# BinaryTrader — Phase 1 Acceptance Evidence

- Phase: 1 of 10 — Foundation and broker integration
- Repository: `ykclassic/BinaryTrader`
- Acceptance review date: 2026-11-29
- Deployment commit reviewed: `074d8556c2fa62adedca751a3daaa1916a924883`
- Frontend: [https://binarytrader.vercel.app](https://binarytrader.vercel.app)
- Backend: [https://binarytrader-api.onrender.com](https://binarytrader-api.onrender.com)
- Execution status: **Disabled**. Public unauthenticated market data only.

## 1. Acceptance summary

Phase 1's objective is to establish a reproducible foundation and demonstrate a working, broker-neutral, read-only market-data path from Deriv's public WebSocket through the FastAPI API to the dashboard.

**Acceptance decision: Phase 1 functional scope is accepted, subject to the limitations recorded below.**

This report distinguishes automated evidence, observed deployment evidence and user-confirmed manual tests. User-confirmed tests are recorded as such; they are not represented as independently captured automated test artifacts.

## 2. Work-package status

| Work package | Status | Evidence |
|---|---|---|
| BT-P1-001 — Repository foundation | PASS | Repository documentation, environment template, dependency lockfiles and contribution conventions are present in `main`. |
| BT-P1-002 — Backend foundation | PASS | FastAPI application, validated settings, structured request logging and liveness/readiness endpoints are deployed. |
| BT-P1-003 — Frontend foundation | PASS | Next.js/TypeScript dashboard deployed; frontend CI passed lint, typecheck and production build. |
| BT-P1-004 — Broker-neutral contracts | PASS | Normalized domain DTOs, adapter protocol, error mapping and adapter contract tests are merged. |
| BT-P1-005 — Deriv public market-data adapter | PASS | Public unauthenticated live validation completed; details in section 3. |
| BT-P1-006 — Data quality and observability | PASS | Freshness, timestamps, reconnect and stale-feed behaviour implemented and validated; details in section 3. |
| BT-P1-007 — Read-only API and UI | PASS | API and dashboard integration verified; no execution routes or browser-to-broker connection. |
| BT-P1-008 — CI and release evidence | PASS | Backend and frontend CI passed; production deployment and integration evidence recorded here. |

## 3. Provider and feed evidence

### Deriv public validation

GitHub Actions live-validation workflow:

- Run: [46199762355](https://github.com/ykclassic/BinaryTrader/actions/runs/46199762355)
- Result: succeeded.
- Active instruments discovered: 95.
- Instruments observed in the bounded live test: 3.
- Observation duration: 60 seconds.
- Live ticks received: 183 total (61 per selected instrument).
- Historical ticks: 100 per selected instrument.
- Median observed receive interval: approximately 1,002 ms.
- p95 observed receive interval: approximately 1,110–1,125 ms.
- Controlled disconnect/reconnect restored the subscription.
- Stale-feed detection was observed after the configured 3-second threshold.

The observed provider-timestamp-to-local-receive deltas are not calibrated one-way network latency. The bounded test does not establish long-term uptime or service-level reliability.

### Deployed integration

The production dashboard and Render request logs provided the following evidence:

| Check | Evidence | Result |
|---|---|---|
| Production dashboard | Dashboard loaded and displayed live market intelligence | PASS |
| API readiness | `GET /api/v1/health/ready` returned HTTP 200 | PASS |
| Instrument discovery | `GET /api/v1/market/instruments` returned HTTP 200; dashboard displayed 95 discovered and 95 active | PASS |
| Feed status | `GET /api/v1/market/feed-status` returned HTTP 200 | PASS |
| Historical ticks | `GET /api/v1/market/instruments/1HZ100V/history?count=100` returned HTTP 200 | PASS |
| Contract metadata | `GET /api/v1/market/instruments/1HZ100V/contracts` returned HTTP 200 | PASS |
| SSE establishment | `GET /api/v1/market/instruments/1HZ100V/stream` returned HTTP 200; dashboard displayed a live quote | PASS |
| Feed freshness | Dashboard displayed provider timestamp, local receive time and Fresh status | PASS |
| SSE interruption/recovery | User confirmed the controlled interruption test recovered successfully | PASS — user-confirmed |
| Duplicate subscription behaviour after recovery | User confirmed all integration checks, including reconnection behaviour, were fully tested | PASS — user-confirmed |
| CORS preflight | User confirmed all integration checks were fully tested | PASS — user-confirmed |

Render request logs observed on 2026-11-29 included successful 200 responses for readiness, instrument discovery, feed status, historical ticks, contract metadata and SSE stream establishment. Recorded backend handler durations included approximately 0.3–0.6 ms for readiness/feed-status, 100–103 ms for instrument discovery, 134.93 ms for the history request and 234.91 ms for contract metadata. The SSE request's 1 ms duration is response establishment timing, not stream lifetime or end-to-end latency.

## 4. CI and deployment evidence

### Backend

- PR #5 merged to `main`.
- Backend CI passed: 108 tests, 91% coverage.
- Required coverage threshold: 90%.
- Ruff and Mypy checks passed as part of the backend workflow.

### Frontend

- Frontend CI passed:
  - `npm ci`
  - ESLint
  - TypeScript typecheck
  - Production build
- Dependency installation is lockfile-based and reproducible through `npm ci`.

### Deployment

- Vercel production deployment: READY.
- Render API deployment: live.
- Frontend API origin: `https://binarytrader-api.onrender.com`.
- Frontend API prefix: `/api/v1`.
- Backend API prefix: `/api/v1`.
- The deployed dashboard successfully consumed the deployed API.

The deployed commit was `074d8556c2fa62adedca751a3daaa1916a924883`.

## 5. Security and scope boundary

The Phase 1 implementation remains public-data-only and read-only:

- No Deriv account token or authenticated broker session.
- No OAuth, PAT, OTP or account authorization.
- No account balances or portfolio access.
- No proposal, buy, sell, cancel or contract-modification operations.
- No demo or live orders.
- No automated trading or strategy execution.
- The browser communicates with FastAPI; it does not connect directly to Deriv.
- No broker credential is required by the public market-data validation workflow.

This acceptance does not authorize trading functionality. Later execution phases require separate explicit approval, security and risk gates, and jurisdiction/product eligibility review.

## 6. Known limitations and non-claims

1. Contract expiry durations, quote currency and stake limits are not established for every instrument. Null/unknown provider values remain unverified; the UI must not infer support.
2. The observed approximately one-second tick cadence does not establish suitability for five-second expiry strategies.
3. The 60-second live validation is not a long-term reliability or uptime test.
4. The deployment is on a free Render web-service plan; it does not establish persistent-worker availability or production-grade 24/7 operation.
5. The Phase 1 system has no durable tick archive or replay/backtesting engine. These are Phase 2 scope.
6. User-confirmed manual integration checks are recorded as attestations, not as CI artifacts.

## 7. Phase 1 exit criteria

| Definition-of-done criterion | Status |
|---|---|
| Clean-clone setup and documented development workflow | PASS — repository setup and lockfiles are present |
| Backend and frontend CI pass | PASS |
| Public Deriv connection and discovery demonstrated | PASS |
| Active instruments and per-symbol contract capabilities exposed | PASS, with unknown metadata retained as unknown |
| Historical ticks and live subscription work | PASS |
| Reconnect and stale-data checks pass | PASS |
| Provider and local receive timestamps are preserved | PASS |
| UI reflects backend health and feed freshness | PASS |
| No account token, trade scope or order operation used | PASS |
| Evidence report records commit, test results, observations and limitations | PASS — this report |

**Phase 1 disposition: ACCEPTED for its defined foundation and public read-only broker-integration scope.**

Acceptance is not a profitability claim, trading readiness declaration, or authorization to enable account connectivity or order execution.

## 8. Next phase

The roadmap's next phase is **Phase 2 — Historical data infrastructure**.

Its initial planning gate should define:
- Durable tick schema and storage grain.
- PostgreSQL retention and partitioning strategy appropriate to available free-tier limits.
- Idempotent ingestion and duplicate handling.
- UTC provider-event and local-receive timestamp preservation.
- Data-quality and gap detection.
- Bounded backfill, retention and storage-budget controls.
- Deterministic replay interfaces and validation tests.
- Backup/export and restore procedures before relying on the archive.

Do not begin strategy, signal, ML or execution implementation as a substitute for completing and validating the historical data foundation.
