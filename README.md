# BinaryTrader

**Multi-broker binary-options trading intelligence platform.**

BinaryTrader supports three user-selectable modes: signal-only, human-in-the-loop, and fully automated execution. Deriv is the first broker integration candidate; broker-specific behavior must remain behind a provider-neutral adapter.

> **Safety status:** Phase 1 is read-only public market data. Demo execution is a later gated phase. Real-money execution is disabled.

## Product direction

- Discover instruments and contract capabilities dynamically; never assume every instrument supports every expiry.
- Research expiry durations from 5 seconds to 5 minutes, subject to verified broker support, feed resolution, latency and contract terms.
- Enforce execution modes server-side:
  - SIGNAL_ONLY: no order placement.
  - HUMAN_APPROVAL: explicit, time-bounded approval plus risk validation.
  - AUTOMATED: order submission only after authorization, data-quality and risk gates.
- Demo-first validation, durable audit trail, no martingale or loss-chasing.
- Fail closed on stale data, unknown capability, uncertain order state or risk-service failure.

## Documentation

- [Technical specification](docs/TECHNICAL_SPECIFICATION.md)
- [Architecture](docs/ARCHITECTURE.md)
- [Phase 1 implementation plan](docs/PHASE_1_PLAN.md)

## Technology direction

- Frontend: Next.js + TypeScript
- Backend: Python + FastAPI
- Streaming: asynchronous Python WebSocket worker
- Persistence: PostgreSQL when durable state is introduced
- Cache/coordination: Redis only where justified
- Tests: pytest, adapter contract tests, frontend lint/typecheck/build
- Hosting: Vercel frontend plus persistent backend/worker hosting, subject to measured WebSocket reliability and resource limits

## Engineering principles

1. Backend-enforced authorization and execution modes.
2. Broker-specific behavior stays behind adapters.
3. UTC timestamps, source timestamps and observable feed quality.
4. Idempotent order commands and durable audit before execution is introduced.
5. No profitability claims from in-sample results or raw win rate alone.
6. Every phase requires test evidence, not merely a merged pull request.

## Status

Repository initialized with product and engineering documentation. Phase 1 implementation has not yet been completed.
