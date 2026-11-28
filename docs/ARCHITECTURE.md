# BinaryTrader — Repository Architecture

This document describes the intended code boundaries for ykclassic/BinaryTrader. It is a target architecture, not a claim that these modules already exist.

## 1. Architectural style

Start with a modular monolith for the API/domain and a separate persistent market-data worker. Keep interfaces stable so components can be separated later without premature microservice overhead.

Dependency direction:

    Presentation -> API -> Application services -> Domain
                                      |                 ^
                                      v                 |
                             Infrastructure adapters --+

Domain and strategy modules must not import provider SDKs or call broker endpoints.

## 2. Runtime components

| Component | Responsibility | Phase |
|---|---|---|
| Next.js frontend | Dashboard and read views | 1 |
| FastAPI backend | Health, config, instrument and feed read APIs | 1 |
| Deriv public adapter | Active symbols, contracts, ticks, history | 1 |
| Market-data worker | WebSocket lifecycle, normalization, freshness | 1 |
| PostgreSQL | Durable domain state | Phase 1 only if justified; full tick persistence in Phase 2 |
| Redis | Cache/coordination only when justified | Later |
| Strategy runner | Evaluate normalized market events | 3 |
| Signal service | Persist and distribute signals | 4 |
| Risk service | Policy decisions for executable intents | 6 |
| Approval service | Human decision and expiry | 7 |
| Execution gateway | Broker order placement | 7/8 |
| Reconciliation worker | Broker/local order reconciliation | 7/8 |

## 3. Directory responsibilities

    frontend/
      app/                 Next.js routes and layouts
      components/          Shared presentation components
      features/            Feature-owned UI and API clients
      lib/                 Typed fetch/client utilities

    backend/app/
      api/                 HTTP routers and request/response schemas
      core/                Settings, logging, errors, dependency wiring
      domain/              Provider-neutral entities, enums and value objects
      brokers/base/        Broker protocol and normalized DTOs
      brokers/deriv/       Deriv-specific transport, mapping and errors
      market_data/         Feed lifecycle, validation, normalization
      instruments/         Discovery and capability cache
      signals/             Signal lifecycle (later)
      strategies/          Strategy interfaces (later)
      risk/                Policy decisions (later)
      execution/            Order orchestration (later; disabled initially)
      persistence/          Repositories and database models
      observability/        Metrics, tracing and health checks

    workers/market_data/   Long-running public market-data process
    docs/                  Specifications, ADRs and operational runbooks
    infrastructure/        Deployment and local service definitions
    scripts/               Developer and maintenance commands
    .github/workflows/     CI workflows

## 4. Broker adapter boundary

Define provider-neutral protocols:

- BrokerMetadata: provider name, API version, supported environments.
- MarketDataAdapter: list active instruments, discover contract capabilities, retrieve history, subscribe to ticks.
- AccountAdapter: later authenticated account metadata and balance access.
- TradingAdapter: later proposal, purchase, open-contract status and settlement operations.

Phase 1 implements only the public market-data subset. An unsupported method must raise an explicit CapabilityNotSupported error; it must never silently simulate success.

Adapter outputs are normalized domain DTOs. Preserve raw provider payloads only in bounded diagnostic logs/fixtures after removing sensitive fields.

## 5. Connection lifecycle

The market-data client should have explicit states:

    STOPPED -> CONNECTING -> CONNECTED -> SUBSCRIBED
       ^                                      |
       |                                      v
       +------ RECONNECTING <- DEGRADED <-----+

- Reconnect with bounded exponential backoff and jitter.
- Recreate subscriptions after reconnect.
- Detect duplicate/out-of-order observations where provider identifiers permit.
- Record receive time separately from provider event time.
- Mark a feed stale after a configurable no-update interval; silence is not a flat market.
- Expose last message time, last valid tick, reconnect count and subscription count.
- Stop cleanly on shutdown and close sockets.

## 6. Data flow

1. Adapter receives provider message.
2. Parser validates schema and maps it to a normalized DTO.
3. Quality layer checks symbol, quote, timestamps and ordering.
4. Worker emits normalized event to in-process consumers in Phase 1.
5. Later phases persist/replay events and fan out to strategy consumers.
6. No strategy or UI consumer can call broker trading methods.

## 7. Configuration and secrets

- Typed settings loaded from environment.
- Commit only .env.example with placeholders.
- Never commit API tokens, OAuth client secrets, sensitive account identifiers or credential-bearing URLs.
- Do not expose broker tokens in frontend NEXT_PUBLIC variables.
- Phase 1 public data needs no broker account credential.
- OAuth credentials and user tokens are introduced later and stored server-side using encrypted secret storage.

## 8. Phase 1 API surface

- GET /health/live: process liveness.
- GET /health/ready: readiness of required local dependencies.
- GET /api/v1/brokers: supported adapter metadata.
- GET /api/v1/instruments: latest discovered instrument snapshot.
- GET /api/v1/instruments/{symbol}/contracts: discovered contract capabilities.
- GET /api/v1/market-data/status: stream state and freshness metadata.

No Phase 1 endpoint may submit or simulate a broker order. Omit execution routes entirely.

## 9. Reliability and performance

- Prefer one persistent WebSocket per required endpoint/session and multiplex subscriptions within documented provider limits.
- Do not poll where subscription is available.
- Bound queues and define backpressure behavior; on overflow, mark data degraded and recover rather than silently dropping ticks.
- Avoid unbounded in-memory history; use bounded ring buffers for UI snapshots.
- Cache instrument metadata with TTL and explicit refresh.
- Do not fan out every tick to every browser by default; aggregate server-side or subscribe by authorized symbol.
- Instrument event-to-receive latency, processing latency, queue depth, reconnects and provider errors.
- Use Decimal for money and timezone-aware UTC datetimes for event times.

## 10. Architecture decision records

Create ADRs when making material choices:
- ADR-001: modular monolith plus separate streaming worker.
- ADR-002: broker-neutral domain contracts.
- ADR-003: execution mode enforced by backend.
- ADR-004: demo-first and live execution disabled by default.
- ADR-005: timestamp, freshness and replay semantics.
