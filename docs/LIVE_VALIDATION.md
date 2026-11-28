# Deriv public market-data live validation

This validation is deliberately opt-in. It connects to Deriv's public unauthenticated
market-data WebSocket and performs read-only discovery and tick operations. It does not
accept, read or require account credentials and contains no proposal, buy, sell, cancel,
account or other trading operation.

## What it measures

The runner at `backend/scripts/validate_deriv_public_feed.py`:

1. Opens the documented public WebSocket endpoint.
2. Calls `active_symbols` and selects active instruments returned by Deriv.
3. Calls `contracts_for` separately for every selected symbol.
4. Retrieves up to 100 historical ticks per selected symbol.
5. Subscribes to live ticks for a configurable observation window.
6. Reports local receive inter-arrival intervals (median, p50 and p95).
7. Reports provider-timestamp-to-local-receive deltas. These are **not calibrated
   one-way network latency** because provider timestamp precision and local clock offset
   are not independently established.
8. Closes the client connection, opens a fresh connection and verifies a new subscription
   yields a tick. This is a controlled client-initiated disconnect, not a simulated
   network partition.
9. Feeds an actual received tick into the production `FeedMonitor`, waits beyond its
   configured freshness threshold and verifies that the monitor marks the feed stale.

The JSON report includes timestamped normalized observations, selected instrument
capabilities, historical samples, tick statistics, reconnect evidence and limitations.
The runner preserves partial evidence on failure and exits non-zero if required checks
fail. It caps retained live tick observations at 5,000 per symbol.

## Local execution

Requirements: Python 3.12 and outbound WebSocket access.

From the repository root:

```bash
cd backend
python -m pip install -r requirements.lock
python -m pip install --no-deps -e .
python scripts/validate_deriv_public_feed.py \
  --duration-seconds 45 \
  --symbol-limit 3 \
  --stale-after-seconds 3 \
  --output artifacts/deriv-live-validation.json
```

To validate explicitly chosen symbols, first ensure they are currently returned as active
by Deriv, then pass them as a comma-separated list:

```bash
python scripts/validate_deriv_public_feed.py \
  --symbols "R_100,1HZ100V" \
  --duration-seconds 60 \
  --stale-after-seconds 3
```

The runner rejects explicitly requested symbols that are absent or inactive in the live
discovery response. Without `--symbols`, it uses the first active symbols returned by
the provider, up to `--symbol-limit`.

## Controlled GitHub Actions execution

Workflow: `.github/workflows/deriv-public-validation.yml`

1. Open the repository's **Actions** tab.
2. Select **Deriv Public Market-Data Validation**.
3. Select **Run workflow**.
4. Choose a 15–300 second observation window, 1–10 symbols and a stale threshold.
5. Optionally supply comma-separated symbols. Leave empty to use the live discovery sample.
6. Start the workflow and inspect its job output.
7. Download the `deriv-live-validation-<run-id>` artifact. It is retained for 14 days.

The workflow is triggered only by `workflow_dispatch`; it does not run on pushes or pull
requests. It uses GitHub-hosted Ubuntu runners with outbound network access, a 20-minute
job timeout, read-only repository permissions and no configured secrets. The workflow
passes inputs through environment variables rather than interpolating them into shell
commands.

## Interpretation and limitations

- A successful run proves only that the selected public API calls worked during that run.
- A finite run does not prove continuous availability or suitability for 5-second expiries.
- Tick receive cadence is measured from local receive timestamps and can be affected by
  runner scheduling and network conditions.
- Provider-to-receive timestamp deltas can be negative if clocks differ; negative samples
  are counted and must not be interpreted as negative network latency.
- The reconnect check proves a fresh client connection and subscription restoration after
  a controlled close. It does not yet prove recovery from every real network failure mode.
- The stale check uses a real Deriv tick as its baseline, then verifies the existing
  `FeedMonitor` after the feed is intentionally stopped.
- No live account, demo account or order execution is involved.
- A failed workflow must be investigated from its job log and JSON artifact; do not
  describe missing measurements as successful.

Do not mark BT-P1-005/006 live validation complete until a successful run's artifact has
been reviewed and the measured values and limitations have been added to the Phase 1
evidence report.
