# BT-P1-003 — Read-only Market Intelligence Dashboard

## Security boundary
The frontend consumes only FastAPI. It does not connect to a broker, hold broker credentials, authenticate an account, or expose trading actions. Live ticks are proxied through FastAPI as server-sent events (SSE). Browser storage is not used for credentials or market data.

## API surface
- GET /api/v1/market/instruments — provider-discovered instrument catalogue.
- GET /api/v1/market/feed-status — normalized connection and freshness.
- GET /api/v1/market/instruments/{symbol}/contracts — exact-instrument capabilities.
- GET /api/v1/market/instruments/{symbol}/history?count=100 — bounded history.
- GET /api/v1/market/instruments/{symbol}/stream — normalized ticks via SSE.
- GET /api/v1/health/ready — process readiness, not feed health.

## Data integrity
No capabilities are inferred across instruments. Null expiry values remain unverified. Quotes are hidden unless the selected stream is live and API feed status is not stale. Provider and local receive timestamps remain separate. FeedStatus does not expose structured provider error history; the UI reports client-observed failures.

## Configuration
Set NEXT_PUBLIC_API_BASE_URL to the FastAPI origin and NEXT_PUBLIC_API_PREFIX to the same path configured by backend BT_API_PREFIX (default `/api/v1`). The dashboard refreshes the provider-discovered instrument catalogue every five seconds with `refresh=true`, updating the backend's shared active-symbol cache so changed availability is observed rather than indefinitely reusing startup discovery. Add the frontend origin to BT_ALLOWED_ORIGINS. Never place tokens or secrets in NEXT_PUBLIC variables.

SSE admission is limited to 20 active connections per API process and 3 per client IP. Client identity uses the direct ASGI peer address by default; X-Forwarded-For is ignored unless the peer belongs to a configured BT_TRUSTED_PROXY_HOSTS IP/CIDR network. Set that variable as a JSON array, for example `BT_TRUSTED_PROXY_HOSTS='["10.0.0.0/8"]'`, only for proxy networks you operate. Run Uvicorn with `--no-proxy-headers` so Uvicorn does not rewrite the direct peer address before this application validates the forwarded chain. Without trusted proxies configured, do not rely on forwarded headers for client identity.

## Limitations
The browser subscribes to one selected instrument at a time. Historical ticks are fetched on selection and not persisted by the frontend. This dashboard is not a signal generator or execution interface.
