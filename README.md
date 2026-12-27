# BinaryTrader

**Provider-neutral binary-options market-data and trading-research platform.**

The released implementation is a public-data, read-only market-monitoring dashboard using the Deriv adapter. Research workflows, paper trading, approval-required execution and automated execution are target capabilities, not currently released functionality.

> **Safety status:** Account authorization, broker proposals, demo orders, paper-trade execution and live order execution are not implemented in the production baseline. No broker credentials are required for public market data.

## Product direction

- Discover instruments and contract capabilities dynamically; never assume every instrument supports every expiry.
- Research expiry durations from 5 seconds to 5 minutes, subject to verified broker support, feed resolution, latency and contract terms.
- Enforce execution modes server-side in later gated phases: `SIGNAL_ONLY`, `HUMAN_APPROVAL`, and `AUTOMATED`.
- Demo-first validation, durable audit trail, no martingale or loss-chasing.
- Fail closed on stale data, unknown capability, uncertain order state or risk-service failure.

## Documentation

- [Technical specification](docs/TECHNICAL_SPECIFICATION.md)
- [Architecture](docs/ARCHITECTURE.md)
- [Phase 0 stabilization report](docs/PHASE_0_STABILIZATION_AND_WORKER_DESIGN.md)
- [Phase 1 market-data foundation plan](docs/PHASE_1_MARKET_DATA_FOUNDATION_PLAN.md)
- [Initial Phase 1 implementation plan](docs/PHASE_1_PLAN.md)
- [P2-001 historical storage schema](docs/BT_P2_001_STORAGE_SCHEMA.md)
- [P2-002 durable market-data persistence](docs/BT_P2_002_DURABLE_PERSISTENCE.md)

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
- `GET /api/v1/health/ready` — API process readiness only; it does not assert dependency health.
- `GET /api/v1/health/dependencies` — database, provider, feed-freshness, ingestion-worker and scheduled-job visibility (introduced in the Phase 0 branch; not in production until the relevant PRs are released).
- `GET /api/v1/market/instruments` — provider-discovered active instruments (requires `BT_MARKET_DATA_ENABLED=true`).
- `GET /api/v1/market/feed-status` — normalized connection and feed-freshness status.
- `GET /api/v1/market/instruments/{symbol}/contracts` — capabilities for the exact active instrument.
- `GET /api/v1/market/instruments/{symbol}/history?count=100` — bounded historical ticks.
- `GET /api/v1/market/instruments/{symbol}/stream` — normalized live ticks over server-sent events (SSE).
- `/docs` — OpenAPI docs in non-production environments.

Copy `../.env.example` to `backend/.env` when running Uvicorn from the `backend/` directory. Set `BT_MARKET_DATA_ENABLED=true` to enable the public Deriv data adapter. Set `BT_MARKET_WATCH_SYMBOLS` to a JSON array of provider-discovered symbols to monitor. The backend settings use the `BT_` prefix. No account token is required for public market data; do not add trading credentials. The public Deriv feed has been live-validated through the opt-in GitHub Actions runner: 95 active instruments were discovered, and three selected symbols returned historical and live ticks during a 60-second observation. This does not establish long-term uptime, production deployment, five-second contract support, or verified expiry/stake limits.

## Technology direction

- Frontend: Next.js + TypeScript read-only Market Intelligence Dashboard (`frontend/`)
- Backend: Python + FastAPI
- Streaming: asynchronous public WebSocket client with Deriv application heartbeat; durable ingestion can run in bounded six-hour GitHub Actions windows (one symbol, five minutes per run)
- Persistence: dedicated Neon PostgreSQL for opt-in durable instrument/tick ingestion (P2-002); the free-resource scheduled pilot is restricted to `1HZ100V`, runs for five minutes every six hours, and does not backfill gaps
- Cache/coordination: Redis only where justified
- Tests: pytest, provider-neutral adapter contract tests
- CI: GitHub Actions backend lint/type-check/tests and frontend lint/typecheck/production build

## Engineering principles

1. Backend-enforced authorization and execution modes.
2. Broker-specific behavior stays behind adapters.
3. UTC timestamps, source timestamps and observable feed quality.
4. Idempotent order commands and durable audit before execution is introduced.
5. No profitability claims from in-sample results or raw win rate alone.
6. Every phase requires test evidence, not merely a merged pull request.


## Frontend

The first release is a read-only Market Intelligence Dashboard.

Production frontend: https://binarytrader.vercel.app

```bash
cd frontend
cp .env.example .env.local
npm install
npm run dev
```

Set `NEXT_PUBLIC_API_BASE_URL` to the FastAPI origin and `NEXT_PUBLIC_API_PREFIX` to the same path configured by backend `BT_API_PREFIX` (default `/api/v1`). The dashboard polls its market views on a short interval. The Phase 0 catalogue change removes forced provider discovery from normal polling and uses a server-side cache with a configurable refresh interval (`BT_MARKET_CATALOGUE_REFRESH_SECONDS`, default 300 seconds); this behavior is not in production until PR #12 is released. Include the frontend origin in backend `BT_ALLOWED_ORIGINS`. The browser calls only the FastAPI API; live ticks are proxied by the backend using SSE. No Deriv token or trading credential belongs in frontend configuration.

See [frontend dashboard/API behavior](docs/FRONTEND_MARKET_INTELLIGENCE.md).
