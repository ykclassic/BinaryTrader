# BinaryTrader

**Multi-broker binary-options trading intelligence platform.**

BinaryTrader supports three user-selectable modes: signal-only, human-in-the-loop, and fully automated execution. Deriv is the first broker integration candidate; provider-specific behavior must remain behind provider-neutral contracts.

> **Safety status:** The current implementation is a read-only backend foundation. No broker adapter, account authorization, demo order, or live order execution is implemented.

## Product direction

- Discover instruments and contract capabilities dynamically; never assume every instrument supports every expiry.
- Research expiry durations from 5 seconds to 5 minutes, subject to verified broker support, feed resolution, latency and contract terms.
- Enforce execution modes server-side in later gated phases: `SIGNAL_ONLY`, `HUMAN_APPROVAL`, and `AUTOMATED`.
- Demo-first validation, durable audit trail, no martingale or loss-chasing.
- Fail closed on stale data, unknown capability, uncertain order state or risk-service failure.

## Documentation

- [Technical specification](docs/TECHNICAL_SPECIFICATION.md)
- [Architecture](docs/ARCHITECTURE.md)
- [Phase 1 implementation plan](docs/PHASE_1_PLAN.md)

## Current backend

Requirements: Python 3.12.

```bash
cd backend
python -m venv .venv
# Activate the virtual environment for your shell.
python -m pip install --upgrade pip
python -m pip install -r requirements.lock
python -m pip install --no-deps -e .
uvicorn app.main:app --reload
```

The API exposes:

- `GET /api/v1/health/live` — process liveness.
- `GET /api/v1/health/ready` — readiness while no external service is required.
- `/docs` — OpenAPI docs in non-production environments.

Copy `../.env.example` to `backend/.env` when running Uvicorn from the `backend/` directory. The backend settings use the `BT_` prefix. Do not place broker credentials in this file.

## Technology direction

- Frontend: Next.js + TypeScript (not yet implemented)
- Backend: Python + FastAPI
- Streaming: asynchronous Python WebSocket worker (not yet implemented)
- Persistence: PostgreSQL when durable state is introduced
- Cache/coordination: Redis only where justified
- Tests: pytest, provider-neutral adapter contract tests
- CI: GitHub Actions backend lint, format, type-check and tests

## Engineering principles

1. Backend-enforced authorization and execution modes.
2. Broker-specific behavior stays behind adapters.
3. UTC timestamps, source timestamps and observable feed quality.
4. Idempotent order commands and durable audit before execution is introduced.
5. No profitability claims from in-sample results or raw win rate alone.
6. Every phase requires test evidence, not merely a merged pull request.
