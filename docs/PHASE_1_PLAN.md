# BinaryTrader — Phase 1 Implementation Plan

- Phase: 1 of 10
- Name: Foundation and broker integration
- Status: In progress — backend read-only data path live-validated; BT-P1-003 dashboard implemented pending CI and integration verification
- Repository: ykclassic/BinaryTrader
- Broker: Deriv public market-data API
- Execution: Disabled; no demo or real orders
- Completion: Evidence-based acceptance criteria

## 1. Objective

Establish a reproducible development foundation and prove BinaryTrader can connect to Deriv's unauthenticated public market-data WebSocket, discover active instruments and contract capabilities, retrieve historical ticks, subscribe to live ticks, normalize responses and expose feed health through a read-only API/UI.

Phase 1 must not request trading authorization or invoke order placement.

## 2. Scope

### Included
- Repository baseline and contribution conventions.
- FastAPI backend and typed configuration.
- Next.js/TypeScript frontend.
- CI for backend tests/lint/type checks and frontend lint/typecheck/build.
- Broker-neutral DTOs and adapter protocols.
- Deriv public WebSocket transport.
- Active-symbol discovery and per-symbol contract capability discovery.
- Historical tick retrieval and live tick subscription.
- Reconnect lifecycle and timestamp/freshness/latency diagnostics.
- Read-only API endpoints and basic instrument/feed-status UI.
- Documentation and local development instructions.

### Excluded
- User authentication and multi-tenant account management.
- Deriv OAuth, PAT handling and OTP-authenticated sessions.
- Account balances or portfolio access.
- Trading proposals, buy, sell, cancel or update contract operations.
- Demo and live orders.
- Strategy signals and ML.
- Persistent tick archive/backtesting engine (Phase 2).
- Payments, deposits, withdrawals or subscription billing.

## 3. Work breakdown

### BT-P1-001 — Repository foundation
- Add README, specification, architecture and Phase 1 plan.
- Add .gitignore, .env.example and contribution guidance.
- Establish backend/frontend roots and dependency lockfiles.
- Define short-lived feature branches, CI-required PRs and review before merge to main.

Acceptance:
- Clean clone follows documented setup.
- No secrets or machine-specific files are tracked.
- Dependency versions are pinned/locked.
- README distinguishes implemented functionality from planned functionality.

### BT-P1-002 — Backend foundation
- FastAPI app factory and versioned router.
- Typed settings with validation and safe defaults.
- Structured logging with request/correlation ID.
- Liveness and readiness endpoints.
- Explicit exception/error response conventions.
- CORS allowlist from environment; no wildcard production configuration.

Acceptance:
- App starts with documented local configuration.
- Health endpoints return correct status.
- Invalid required configuration fails startup with actionable non-secret error.
- Logs do not contain tokens or sensitive payloads.

### BT-P1-003 — Frontend foundation
- Next.js + TypeScript app.
- Typed API client and environment validation.
- Minimal dashboard with broker/feed status and instrument explorer.
- Loading, empty, stale, disconnected and error states.
- No broker credentials stored in browser storage.

Acceptance:
- Lint, typecheck and production build pass.
- UI clearly labels public market-data and read-only status.
- UI never shows connected/healthy when API reports degraded or stale.

### BT-P1-004 — Broker-neutral contracts
- Define normalized Instrument, ContractCapability, Tick, FeedStatus and BrokerError types.
- Define MarketDataAdapter protocol.
- Define explicit unsupported-capability error.
- Add adapter contract tests with fixtures.

Acceptance:
- Domain packages contain no Deriv-specific response fields or imports.
- Adapter fixture tests validate normalization and error mapping.
- Unknown durations, contract types and fields remain unknown, not guessed.

### BT-P1-005 — Deriv public market-data adapter
- Implement public WebSocket connection using current documented endpoint.
- Implement active_symbols discovery.
- Implement contracts_for per symbol.
- Implement ticks_history.
- Implement ticks subscription.
- Validate inbound messages and provider errors.
- Add bounded reconnect with jitter, heartbeat handling where supported and resubscription.

Acceptance:
- Public connection works without an account token.
- Active symbols are retrieved and normalized.
- Contract capabilities are retrieved per symbol, never generalized across symbols.
- Historical ticks retain provider timestamps.
- Live tick stream produces normalized events.
- Reconnect restores subscriptions without duplicate consumer registration.
- Rate-limit errors trigger backoff and degraded status.

### BT-P1-006 — Data quality and observability
- Record provider event timestamp and local receive timestamp separately.
- Compute receive latency/event lag where clock assumptions permit.
- Detect stale feed, malformed quote, invalid timestamp, duplicate and out-of-order ticks where identifiers permit.
- Expose connection state, last message, last valid tick, reconnect count and error category.
- Add bounded in-memory latest-tick cache only; no unbounded accumulation.

Acceptance:
- Stale feed is explicitly marked stale.
- Invalid messages do not update last-valid-tick time.
- Out-of-order data is not silently treated as current.
- Metrics/logs support diagnosis without recording secrets.

### BT-P1-007 — Read-only API and UI
- Expose broker metadata, instrument list, per-symbol contract capabilities and market-data status.
- Display last update and feed quality.
- No execution routes.

Acceptance:
- API schemas are documented and typed.
- UI states match backend feed status.
- No endpoint can place, cancel or modify a trade.
- Automated test confirms execution capability is absent/disabled.

### BT-P1-008 — CI and release evidence
- Backend formatting/lint, tests and type checks.
- Frontend lint, typecheck and build.
- Adapter contract tests run without live provider access.
- Network integration tests are separately marked and run manually or on controlled schedule.
- Add CI status badge only after workflow is verified.

Acceptance:
- Required CI checks pass on PR.
- CI is deterministic and does not require personal credentials.
- No live broker account or order operation is used by CI.

## 3A. Current implementation status (2026-11-28)

| Work package | Status | Evidence / remaining work |
|---|---|---|
| BT-P1-001 | Complete | Repository conventions, environment template and contributor guidance are in main. |
| BT-P1-002 | Complete | FastAPI app factory, validated settings, structured logging and health endpoints. |
| BT-P1-004 | Complete | Provider-neutral models/protocol, reusable adapter fixture tests and normalized broker errors. |
| BT-P1-005 | Implemented; live-validated | Public Deriv WebSocket live validation discovered 95 active instruments and successfully retrieved contract metadata, historical ticks and live ticks for three selected instruments. |
| BT-P1-006 | Implemented; selected scenarios live-validated | Live test observed approximately 1-second tick cadence, controlled reconnect/resubscription and stale-feed detection. It did not test an uncontrolled network partition or long-term reliability. |
| BT-P1-007 | API/UI implementation in progress | Added read-only per-instrument contracts/history endpoints and SSE tick proxy; BT-P1-003 dashboard consumes broker-neutral API contracts. Awaiting CI and browser/API integration verification. |
| BT-P1-008 | Backend CI established; frontend CI added in this PR | Backend CI evidence is recorded below. Frontend lint, typecheck and production build workflow is added; result pending. |


### BT-P1-003 frontend implementation (2026-11-29)

- Dashboard: `frontend/` — Next.js App Router and strict TypeScript.
- Read-only views: market overview, grouped/searchable instrument explorer, SSE live monitor, per-symbol capabilities, historical ticks and system health.
- API additions: per-instrument contracts, bounded history and SSE endpoints; all remain GET-only.
- No browser-to-Deriv connection, broker credential storage, account authorization, proposal or order operation.
- UI hides the selected quote unless the stream is live and the normalized feed status is fresh.
- Null expiry fields remain explicitly unverified.
- Frontend CI: `.github/workflows/frontend-ci.yml` (lint, typecheck, production build); execution evidence pending.

### Live Deriv validation evidence (2026-11-29)

- Workflow run: [46199762355](https://github.com/ykclassic/BinaryTrader/actions/runs/46199762355) — succeeded.
- Provider discovery: 95 instruments returned and active.
- Three provider-discovered instruments were observed for 60 seconds; 183 ticks total (61 per instrument).
- Median receive intervals were approximately 1,002 ms; p95 approximately 1,110–1,125 ms.
- Historical retrieval returned 100 ticks per selected instrument.
- Controlled client disconnect/reconnect restored a live subscription; stale detection was observed after the configured 3-second threshold.
- Provider timestamp-to-receive deltas are not calibrated one-way network latency.
- Contract expiry, currency and stake limits remained null/unverified in the normalized evidence. Do not infer short-expiry support.

### Merged backend evidence

- Merge commit: `5269d8ee50cdb826236fa1bd2e3688d83147ee6f`
- Pull request: [#2 — Deriv public market data and feed observability](https://github.com/ykclassic/BinaryTrader/pull/2)
- GitHub Actions: [main CI run](https://github.com/ykclassic/BinaryTrader/actions/runs/46192372278)
- Tests: 69 passed.
- Coverage: 90.05% (required threshold: 90%).
- Ruff lint: passed.
- Mypy: passed.

### Opt-in live validation runner

- Runner: `backend/scripts/validate_deriv_public_feed.py`
- Workflow: `.github/workflows/deriv-public-validation.yml` (manual `workflow_dispatch` only)
- Procedure: [Live validation guide](LIVE_VALIDATION.md)
- The workflow uses public unauthenticated market data only, read-only repository permissions, no secrets, a bounded runtime and a downloadable JSON evidence artifact.
- Runner unit tests cover percentile/cadence calculations and active-symbol selection. The live provider checks are not executed in normal CI.

### Explicitly unverified

- A live connection to Deriv's public WebSocket.
- Live active-symbol count and per-symbol contract response samples.
- Live historical tick retrieval and streaming cadence.
- Real-network reconnect behavior and rate-limit response behavior.
- Median/p95 receive latency.
- Deployment on a persistent worker host.

These are not inferred from mocked tests. Keep them marked **not measured** until a controlled integration run records provider responses and timestamps.

## 4. Implementation order

1. BT-P1-001 repository foundation.
2. BT-P1-002 backend skeleton and health.
3. BT-P1-004 domain contracts and adapter protocol.
4. BT-P1-005 Deriv public adapter.
5. BT-P1-006 feed quality and observability.
6. BT-P1-003 frontend foundation.
7. BT-P1-007 read-only API/UI integration.
8. BT-P1-008 CI hardening and acceptance evidence.

Validate backend contracts before building the UI around them.

## 5. Phase 1 test matrix

| Area | Required test |
|---|---|
| Configuration | Missing/invalid settings fail safely |
| Health | Liveness and readiness semantics |
| Adapter mapping | Recorded provider fixtures normalize correctly |
| Symbol discovery | Empty, malformed and valid response handling |
| Contract discovery | Unsupported symbol/contract and unknown duration handling |
| Historical ticks | Timestamp, count, empty result and provider error |
| Streaming | Connect, subscribe, disconnect, reconnect, resubscribe |
| Data quality | Stale, duplicate, out-of-order and malformed ticks |
| Rate limiting | Backoff without reconnect storm |
| API | Read-only contract and error schemas |
| Frontend | Loading, stale, degraded, disconnected and error states |
| Security | No secrets in client bundle/logs; no execution route |
| CI | Deterministic checks pass without broker credentials |

## 6. Definition of done

Phase 1 is complete only when:
1. A clean clone can be installed and run using the documentation.
2. Backend and frontend CI checks pass.
3. Deriv public endpoint discovery works with a recorded test procedure.
4. Active instruments and per-symbol contract capabilities are visible.
5. Historical tick retrieval and live tick subscription work.
6. Reconnect and stale-data tests pass.
7. Source timestamps and receive timestamps are preserved.
8. UI accurately reports health and data freshness.
9. No account token, trade scope, buy/sell operation or live order is used.
10. A Phase 1 evidence report records commit SHA, test results, provider observations, known limitations and remaining risks.

## 7. Risks and mitigations

| Risk | Mitigation |
|---|---|
| Broker API changes | Pin/record schema version; adapter contract tests |
| Provider rate limits | Reuse connections, subscribe, pace requests, back off |
| Feed granularity unsuitable for 5s | Measure update cadence; keep 5s research-only |
| Clock skew | Record source and receive timestamps; monitor system clock |
| WebSocket instability on free hosting | Validate persistent worker hosting before deployment |
| Instrument capability changes | TTL cache and refresh |
| False health indication | Derive status from last valid tick and connection state |
| Scope creep into execution | No trade credentials or order methods in Phase 1 |

## 8. Evidence report template

- Repository commit:
- Date/time UTC:
- Backend CI:
- Frontend CI:
- Deriv public connection: Not measured until the opt-in GitHub Actions workflow has been run; mocked WebSocket tests are separate.
- Active-symbol count: Not measured — fixture data only.
- Contract-capability samples: Mocked per-symbol contract fixture; live provider sample not measured.
- Historical tick test: Mocked response test passed; live provider retrieval not measured.
- Live tick test: Mocked subscription response test passed; live stream not measured.
- Observed tick cadence: Not measured.
- Median/p95 receive latency: Not measured.
- Disconnect/reconnect test: Deterministic mocked/service retry tests passed; real provider reconnect not measured.
- Stale-data test: Deterministic freshness and out-of-order tests passed.
- API/UI verification: API tested with FastAPI TestClient and a fixture adapter; UI not implemented.
- Security boundary verification: No account authentication, trade scope or execution endpoints in this milestone.
- Known limitations: No live Deriv integration evidence, frontend dashboard, or deployment.
- Phase 2 blockers: Live provider validation, frontend foundation and dashboard implementation.

Do not fill unknown values with estimates. Mark them not measured.
