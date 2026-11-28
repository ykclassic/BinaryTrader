# BinaryTrader — Formal Technical Specification

- Status: Approved product direction; implementation specification
- Repository: ykclassic/BinaryTrader
- Version: 1.0
- Date: 2026-11-28
- First broker candidate: Deriv
- Initial environment: Local development and read-only public market data
- Execution: Disabled

## 1. Executive summary

BinaryTrader is a multi-broker binary-options trading intelligence application. It discovers supported instruments and contract capabilities, consumes market data, evaluates strategies, produces auditable signals, applies risk controls, and—only in later explicitly authorized phases—routes eligible orders to a connected broker.

The application supports three user-selectable modes:

1. SIGNAL_ONLY: generate and record signals; execution is structurally unavailable.
2. HUMAN_APPROVAL: generate signals and request explicit, time-bounded approval; approval never bypasses risk checks.
3. AUTOMATED: submit eligible orders automatically after all authorization, data-quality and risk gates pass.

All modes share the same signal, data-quality, risk-policy and audit infrastructure. Mode selection is persisted and enforced by the backend. A frontend toggle is not an authorization boundary.

The product target is all instruments and contract types actually available to the connected user through a broker, with short expiry research from 5 to 300 seconds. Availability is discovered at runtime. No component may assume a symbol supports a contract type or duration without broker evidence.

## 2. Goals

- Broker-independent strategy and signal domain.
- Dynamic discovery of instruments, contract types, durations and trading status.
- Low-latency market-data ingestion with source timestamps.
- Strategy evaluation separated from broker execution.
- Account-level execution-mode configuration.
- Strict risk controls and global/account kill switches.
- Reproducible historical replay and backtesting.
- Durable signal, approval, order-intent, broker-response and settlement records.
- Strategy evaluation using expected value, calibration, drawdown and out-of-sample evidence.

## 3. Non-goals and prohibitions

### Phase 1 non-goals
- No authenticated broker account connection.
- No authenticated trading session or trade scope.
- No account-changing API call, proposal-to-trade flow, contract purchase, sell or cancellation.
- No demo or real-money order execution.
- No strategy-driven orders, ML training or automated optimization.
- No profitability or production-readiness claims.
- No deposit, withdrawal, wallet transfer or payment functionality.

### Product-wide prohibitions
- No martingale, stake doubling, loss chasing or automatic risk escalation.
- No bypass of broker restrictions, regional restrictions, account permissions or user consent.
- No execution on stale, out-of-sequence, incomplete or unapproved market data.
- No execution when payout/contract economics are unknown or outside configured bounds.
- No blind retry after an ambiguous order response; reconcile first.
- No frontend-only enforcement of execution mode or risk policy.

## 4. User, tenancy and account model

The initial design is single-user capable but must not preclude multi-user SaaS operation.

Core entities:
- User: application identity.
- BrokerConnection: broker, external account identifier, environment (demo/real), credential reference, granted scopes, connection state and verification timestamps.
- TradingProfile: account-level mode, permitted broker accounts, instrument allow/deny lists, expiry range, strategy assignments and risk-policy reference.
- StrategyDefinition: versioned strategy configuration and code/model version.
- Signal: immutable decision snapshot with data references, strategy version, probability estimate, payout assumptions and expiry.
- Approval: user decision, approver, expiry deadline and signal hash.
- OrderIntent: immutable request prepared for execution; unique idempotency key and authorization snapshot.
- BrokerOrder: broker identifiers, accepted/rejected state and broker response metadata.
- Settlement: broker-reported outcome, payout, profit/loss and settlement timestamp.
- AuditEvent: append-only security and lifecycle event.

Tenant-owned rows require tenant/user ownership enforcement. Broker credentials must never be stored in plaintext application tables or returned to the frontend.

## 5. Functional requirements

### FR-01 Broker adapters
Define a common broker interface and capability model. Broker-specific API payloads must not leak into strategy or signal domain models.

### FR-02 Dynamic instrument discovery
Retrieve active symbols and normalize symbol identifiers, display names, market categories, trading status and source metadata.

### FR-03 Contract capability discovery
For each active symbol, query available contract types and supported duration/bounds. Cache with bounded TTL and refresh on errors or expiry. Do not infer support from another symbol or account.

### FR-04 Market data
Support historical tick retrieval and live tick subscriptions. Preserve broker event time, local receive time, symbol, quote precision, source and sequence/order metadata when available.

### FR-05 Data quality
Calculate freshness, receive latency, event-time lag, duplicate/out-of-order observations, gaps and connection health. Mark feeds unusable when configured thresholds are exceeded.

### FR-06 Strategy isolation
Strategies consume normalized market events and emit candidate signals. They cannot call broker APIs, read secrets or place orders.

### FR-07 Execution modes
Enforce SIGNAL_ONLY, HUMAN_APPROVAL and AUTOMATED on the backend. Mode changes are audited and require revalidation of account permissions.

### FR-08 Approval workflow
Bind approval to a signal hash, exact instrument, contract type, direction, stake, expiry, quoted payout/price and deadline. Any material change invalidates approval. Expired approvals cannot execute.

### FR-09 Risk policy
A central risk service evaluates account state, exposure, stake, daily loss, drawdown, consecutive-loss policy, instrument limits, expiry limits and kill-switch state. It must fail closed.

### FR-10 Execution gateway
Only the execution service may invoke broker order-placement operations. It accepts an authorized, risk-approved OrderIntent, applies idempotency and persists state transitions. This is out of Phase 1.

### FR-11 Reconciliation
Broker state is authoritative for broker execution and settlement. Local intents and orders must reconcile after disconnects and ambiguous responses. Never blindly retry a possibly accepted order.

### FR-12 Auditability
Record mode changes, credential events, strategy versions, signals, approvals, risk decisions, order requests/responses, state transitions, settlements and kill-switch actions.

## 6. Execution mode contract

| Mode | Signal generation | Approval | Order placement |
|---|---:|---:|---:|
| SIGNAL_ONLY | Yes | No | Forbidden |
| HUMAN_APPROVAL | Yes | Required | Only after valid approval and risk pass |
| AUTOMATED | Yes | Not required per trade | Only after all authorization and risk gates |

Default mode is SIGNAL_ONLY. Missing, malformed or unknown mode values fail closed. The API must not expose an order-placement path to a SIGNAL_ONLY profile. Enforce this in service authorization and tests, not only route visibility.

## 7. Short-expiry constraints

The target research interval is 5–300 seconds. It is not a promise of broker availability or sufficient market-data resolution.

For each candidate contract, require:
- Broker confirms instrument is active.
- Broker confirms requested contract type is available.
- Broker confirms requested duration is within returned bounds and valid increments.
- Feed resolution and update frequency are suitable for the expiry.
- Measured end-to-end latency and clock uncertainty fit a documented budget.
- Proposal/payout is fresh and remains valid for the broker-defined interval.
- Settlement semantics and quote source are understood.

Deriv's published terms state market prices are updated at most once per second and selling Digital Options may not be possible within 15 seconds before expiry. Five-second strategies therefore remain research-only until empirical tests establish usable signal and execution behavior. Do not assume early close is available.

## 8. Deriv integration

Deriv is the first integration candidate, not a permanent product dependency.

Official references:
- API overview: https://developers.deriv.com/docs/intro/api-overview/
- Authentication: https://developers.deriv.com/docs/intro/authentication/
- OAuth 2.0: https://developers.deriv.com/docs/intro/oauth/
- Market data: https://developers.deriv.com/docs/data/
- Active symbols: https://developers.deriv.com/docs/data/active-symbols/
- Contracts for symbol: https://developers.deriv.com/docs/data/contracts-for/
- Ticks: https://developers.deriv.com/docs/data/ticks/
- Tick history: https://developers.deriv.com/docs/data/ticks-history/
- Trading operations: https://developers.deriv.com/docs/trading/
- API limits: https://developers.deriv.com/docs/limits/
- Trading terms: https://deriv.com/terms-and-conditions/trading-terms

Integration sequence:
1. Phase 1: unauthenticated public market-data connection only.
2. Later phase: register application and implement OAuth 2.0 authorization-code flow with PKCE; validate state; keep tokens server-side; request least privilege.
3. Later phase: retrieve account-specific OTP and connect to the correct demo WebSocket endpoint.
4. Demo execution only after explicit phase gate, contract tests and risk controls.
5. Real-account support requires separate legal, product, security and operational authorization.

Do not implement legacy authorize(token) assumptions without checking current API version. Current documentation describes REST token authentication and authenticated WebSocket URLs obtained through an OTP endpoint. Current OAuth documentation states access tokens expire and Deriv does not issue refresh tokens.

Phase 1 must not request trade scope or call buy, sell, cancel or other account-changing endpoints.

### Jurisdiction gate
Before offering any broker connection or live trading, verify the exact contracting Deriv entity, customer eligibility in Nigeria, product availability, regulatory status and applicable terms using current primary sources and qualified legal advice. This specification does not assert Deriv is authorized by Nigeria's SEC or that a particular product is legally available to Nigerian residents.

## 9. Proposed architecture

- Frontend: Next.js + TypeScript. Dashboard, connection status, instrument explorer, signals and profile settings.
- Backend API: FastAPI. Authentication, profile configuration, read APIs, health and readiness.
- Market-data service: asynchronous Python WebSocket client, normalization, freshness and reconnect logic.
- Broker adapters: provider-specific clients implementing common interfaces and capability discovery.
- Strategy service: isolated deterministic evaluation; no broker credentials or execution permissions.
- Risk service: independent policy evaluation; mandatory for every executable intent.
- Execution service: isolated order gateway; disabled until later phase.
- Persistence: PostgreSQL for durable state and audit.
- Cache/coordination: Redis only where needed for shared ephemeral state, rate limiting or worker coordination.
- Workers: persistent processes for streaming, strategy evaluation and later reconciliation.
- Observability: structured logs, metrics, traces/correlation IDs, alerting and health endpoints.

Start as a modular monolith plus a separately running market-data worker. Split services only when independent scaling, isolation or failure containment justifies the operational cost.

## 10. Repository layout

    BinaryTrader/
    ├── frontend/
    │   ├── app/
    │   ├── components/
    │   ├── features/
    │   ├── lib/
    │   └── tests/
    ├── backend/
    │   ├── app/
    │   │   ├── api/
    │   │   ├── core/
    │   │   ├── domain/
    │   │   ├── brokers/
    │   │   │   ├── base/
    │   │   │   └── deriv/
    │   │   ├── market_data/
    │   │   ├── instruments/
    │   │   ├── signals/
    │   │   ├── strategies/
    │   │   ├── risk/
    │   │   ├── execution/
    │   │   ├── persistence/
    │   │   └── observability/
    │   └── tests/
    ├── workers/
    │   └── market_data/
    ├── docs/
    ├── infrastructure/
    ├── scripts/
    ├── .github/workflows/
    ├── .env.example
    ├── .gitignore
    └── README.md

Create directories as implementation needs arise; do not add empty scaffolding without a consumer.

## 11. Core domain contracts

### Broker capability
A normalized capability record includes broker and environment, canonical/provider symbol, active/tradable state, market category, contract type, min/max duration and allowed increments, quote currency/precision where provided, proposal availability/freshness, provider observation timestamp and cache expiry.

Unknown values remain unknown; never substitute inferred defaults.

### Market tick
A normalized tick includes broker, symbol, quote, provider event timestamp (UTC), local receive timestamp (UTC), source connection/session ID, sequence/provider tick ID if supplied, and data-quality status.

Use UTC-aware timestamps internally. Store event time and receive time separately. Never overwrite provider time with local time.

### Signal
An immutable signal includes signal ID, strategy ID/version, broker/instrument, contract type/direction, proposed duration, probability estimate/calibration metadata, payout snapshot/timestamp, expected-value calculation/assumptions, market-data references, generated time, validity deadline and quality/risk status.

Do not present estimates as calibrated probabilities until calibration is demonstrated on appropriate out-of-sample data.

## 12. Non-functional requirements

- Safety: fail closed for authorization, data-quality and risk-service failures.
- Security: secrets server-side; least privilege; encrypted transport; no token logging; secure session and CSRF controls.
- Reliability: bounded exponential reconnect with jitter; resubscribe idempotently; detect stale streams.
- Performance: measure ingestion-to-signal and API latency; derive budgets from observed behavior.
- Correctness: UTC-aware time, decimal arithmetic for monetary values, idempotent state transitions.
- Maintainability: typed contracts, adapter contract tests, lint/type checks and migrations.
- Audit: append-only critical lifecycle records.
- Privacy: collect only necessary information; define retention/deletion before production.
- Availability: no 24/7 execution promise until hosting, reconnect, failover and monitoring are proven.

## 13. Numerical correctness

- Use Decimal/fixed-point for stake, payout, balance and P&L; do not use binary floating point for money.
- Record broker payout convention: gross return, net profit or multiplier.
- For stake S, net win profit W and win probability p, expected value is EV = pW - (1-p)S, before additional fees or slippage.
- Store strategy/model versions with every signal.
- Separate broker settlement from internally inferred outcome.
- Distinguish rejected, expired, voided, cancelled and unresolved contracts.

## 14. Testing and release gates

- Unit tests for domain rules, decimal calculations, expiry validation and state machines.
- Adapter contract tests using recorded fixtures and schema validation.
- Integration tests against public endpoints with network-dependent tests marked separately.
- Deterministic replay tests for historical market data.
- Failure tests for disconnects, stale/out-of-order ticks, duplicate messages, rate limits and reconnect storms.
- Security tests proving SIGNAL_ONLY cannot reach any order path.
- Later execution tests simulate timeout-after-submit and verify reconciliation prevents duplicate orders.
- No live-account tests in CI.

## 15. Ten-phase roadmap

1. Foundation and broker integration: repository, CI, backend/frontend skeleton, adapter contract, Deriv public market-data discovery and streaming.
2. Historical data infrastructure: durable tick storage, retention, replay and timestamp/data-quality validation.
3. Strategy engine: deterministic, independently testable strategies.
4. Signal intelligence: signal ranking, probability estimation, calibration and expected value.
5. Backtesting: tick-aware replay, payout assumptions, walk-forward and out-of-sample evaluation.
6. Risk management: central policy service, limits, circuit breakers and audit trail.
7. Human-in-the-loop demo execution: approval lifecycle and demo execution after explicit authorization.
8. Automated demo execution: mode enforcement, idempotency, reconciliation and operational safety.
9. Multi-broker expansion: second broker selected on API, legal, market-data and execution evidence.
10. Controlled production release: jurisdiction review, security assessment, operational readiness and explicit live-trading authorization.

Each phase must pass its own acceptance criteria; merge status alone is not completion evidence.
