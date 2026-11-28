# Contributing

## Workflow
1. Create a short-lived branch from `main`.
2. Keep changes focused and add tests for behavior changes.
3. Run backend checks locally before opening a pull request.
4. Require passing CI and review before merging; do not push directly to `main`.

## Backend setup
Requirements: Python 3.12.

```bash
cd backend
python -m venv .venv
# Activate the virtual environment for your shell.
python -m pip install --upgrade pip
python -m pip install -r requirements.lock
python -m pip install --no-deps -e .
pytest
ruff check app tests
mypy app
```

## Safety boundaries
- Phase 1 is public-market-data and read-only.
- Never commit broker credentials or expose them through frontend variables.
- Do not add account authorization, order placement, cancellation, or execution routes in Phase 1.
- Domain contracts remain provider-neutral; provider payloads are mapped at adapter boundaries.
- Use `Decimal` for monetary/price values and timezone-aware timestamps.
