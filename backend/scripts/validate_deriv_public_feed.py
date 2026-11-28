"""Opt-in live validation of Deriv's unauthenticated, read-only market-data API.

This runner has no account-authentication or trading operations. It connects only to
Deriv's public WebSocket endpoint and writes normalized observations to a JSON report.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import math
import sys
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from itertools import pairwise
from pathlib import Path
from statistics import median
from typing import Any

from app.brokers.deriv.adapter import DEFAULT_PUBLIC_WS_URL, DerivMarketDataAdapter
from app.domain.models import Instrument, Tick
from app.services.feed_monitor import FeedMonitor

LOGGER = logging.getLogger("binarytrader.live_validation")
MAX_RECORDED_TICKS_PER_SYMBOL = 5000


def utc_now() -> datetime:
    return datetime.now(UTC)


def iso(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def percentile(values: list[float], quantile: float) -> float | None:
    """Return a nearest-rank percentile without requiring a large statistics sample."""
    if not values:
        return None
    ordered = sorted(values)
    index = max(0, math.ceil(quantile * len(ordered)) - 1)
    return round(ordered[index], 3)


def summarize_ticks(ticks: list[Tick]) -> dict[str, Any]:
    """Summarize local receive cadence and provider-to-receive timestamp deltas."""
    receive_intervals_ms = [
        (current.received_at - previous.received_at).total_seconds() * 1000
        for previous, current in pairwise(ticks)
    ]
    timestamp_deltas_ms = [
        (tick.received_at - tick.provider_timestamp).total_seconds() * 1000
        for tick in ticks
    ]
    positive_intervals = [value for value in receive_intervals_ms if value >= 0]
    return {
        "tick_count": len(ticks),
        "first_provider_timestamp": iso(ticks[0].provider_timestamp) if ticks else None,
        "last_provider_timestamp": iso(ticks[-1].provider_timestamp) if ticks else None,
        "first_received_at": iso(ticks[0].received_at) if ticks else None,
        "last_received_at": iso(ticks[-1].received_at) if ticks else None,
        "receive_interval_ms": {
            "median": round(median(positive_intervals), 3) if positive_intervals else None,
            "p50": percentile(positive_intervals, 0.50),
            "p95": percentile(positive_intervals, 0.95),
            "minimum": round(min(positive_intervals), 3) if positive_intervals else None,
            "maximum": round(max(positive_intervals), 3) if positive_intervals else None,
        },
        # This is an observed timestamp delta, not a one-way network latency measurement.
        # Clock offset and provider timestamp precision are not independently calibrated.
        "provider_to_receive_delta_ms": {
            "median": round(median(timestamp_deltas_ms), 3) if timestamp_deltas_ms else None,
            "p50": percentile(timestamp_deltas_ms, 0.50),
            "p95": percentile(timestamp_deltas_ms, 0.95),
            "negative_sample_count": sum(value < 0 for value in timestamp_deltas_ms),
        },
    }


def tick_record(tick: Tick) -> dict[str, Any]:
    return {
        "symbol": tick.symbol,
        "quote": str(tick.quote),
        "provider_timestamp": iso(tick.provider_timestamp),
        "received_at": iso(tick.received_at),
        "provider_to_receive_delta_ms": round(
            (tick.received_at - tick.provider_timestamp).total_seconds() * 1000, 3
        ),
    }


def error_record(exc: Exception) -> dict[str, str]:
    """Avoid including arbitrary exception payloads or connection details in artifacts."""
    return {"type": type(exc).__name__, "message": str(exc)[:300]}


async def collect_ticks(
    stream: AsyncIterator[Tick],
    stop: asyncio.Event,
    collected: list[Tick],
) -> None:
    async for tick in stream:
        if stop.is_set():
            return
        if len(collected) < MAX_RECORDED_TICKS_PER_SYMBOL:
            collected.append(tick)


def instrument_validation_passed(
    selected_count: int, records: list[dict[str, Any]]
) -> bool:
    """Require a non-empty selection and successful evidence for every selected symbol."""
    return (
        selected_count > 0
        and len(records) == selected_count
        and all(
            bool(item.get("contract_capabilities", {}).get("retrieved"))
            and bool(item.get("historical_ticks", {}).get("retrieved"))
            for item in records
        )
    )


def choose_instruments(
    instruments: tuple[Instrument, ...],
    requested_symbols: list[str],
    symbol_limit: int,
) -> list[Instrument]:
    active = {instrument.symbol: instrument for instrument in instruments if instrument.is_active}
    if requested_symbols:
        missing = [symbol for symbol in requested_symbols if symbol not in active]
        if missing:
            raise ValueError(
                "Requested symbols were not returned as active by Deriv: "
                + ", ".join(missing)
            )
        return [active[symbol] for symbol in requested_symbols]
    return list(active.values())[:symbol_limit]


async def run_validation(args: argparse.Namespace) -> dict[str, Any]:
    started_at = utc_now()
    report: dict[str, Any] = {
        "schema_version": 1,
        "validation": "deriv_public_market_data",
        "started_at": iso(started_at),
        "endpoint": DEFAULT_PUBLIC_WS_URL,
        "authentication": "none — public market-data endpoint",
        "execution_scope": "read-only; no proposals, account calls or orders",
        "configuration": {
            "sample_duration_seconds": args.duration_seconds,
            "symbol_limit": args.symbol_limit,
            "requested_symbols": args.symbols,
            "stale_after_seconds": args.stale_after_seconds,
        },
        "checks": {},
        "instruments": [],
        "stream_observations": {},
        "controlled_reconnect": {},
        "stale_feed_validation": {},
        "limitations": [
            (
                "Provider-to-receive timestamp deltas include unknown clock offset and "
                "provider timestamp precision; they are not calibrated one-way network latency."
            ),
            (
                "The disconnect test is client-initiated and validates reconnect/"
                "resubscription, not an uncontrolled network partition."
            ),
            (
                "A finite observation window does not establish long-term availability "
                "or suitability for 5-second contracts."
            ),
        ],
    }
    adapter = DerivMarketDataAdapter(websocket_url=DEFAULT_PUBLIC_WS_URL)
    selected: list[Instrument] = []
    all_ticks: dict[str, list[Tick]] = {}
    try:
        await adapter.connect()
        status = await adapter.get_feed_status()
        report["checks"]["public_websocket_connection"] = {
            "passed": status.state.value in {"connected", "subscribed"},
            "state": status.state.value,
            "connected_at": iso(status.connected_at),
            "authentication_required": False,
        }

        report["checks"]["active_symbol_discovery"] = {
            "passed": False,
            "provider_returned_count": 0,
            "active_count": 0,
            "sample": [],
            "error": None,
        }
        try:
            instruments = tuple(await adapter.list_active_instruments())
        except Exception as exc:
            report["checks"]["active_symbol_discovery"]["error"] = error_record(exc)
            raise
        active_instruments = [item for item in instruments if item.is_active]
        report["checks"]["active_symbol_discovery"].update({
            "passed": bool(active_instruments),
            "provider_returned_count": len(instruments),
            "active_count": len(active_instruments),
            "sample": [
                {"symbol": item.symbol, "display_name": item.display_name, "market": item.market}
                for item in active_instruments[: min(10, len(active_instruments))]
            ],
        })
        if not active_instruments:
            raise RuntimeError("Deriv returned no active instruments.")

        selected = choose_instruments(
            instruments, args.symbols, args.symbol_limit
        )
        if not selected:
            raise RuntimeError("No instruments were selected for validation.")

        for instrument in selected:
            item: dict[str, Any] = {
                "symbol": instrument.symbol,
                "display_name": instrument.display_name,
                "market": instrument.market,
            }
            try:
                capabilities = await adapter.get_contract_capabilities(instrument.symbol)
                item["contract_capabilities"] = {
                    "retrieved": True,
                    "count": len(capabilities),
                    "items": [
                        capability.model_dump(mode="json") for capability in capabilities
                    ],
                }
            except Exception as exc:
                item["contract_capabilities"] = {
                    "retrieved": False,
                    "error": error_record(exc),
                }
            try:
                history = await adapter.get_historical_ticks(instrument.symbol, count=100)
                item["historical_ticks"] = {
                    "response_received": True,
                    "retrieved": bool(history),
                    "count": len(history),
                    "sample": [tick_record(tick) for tick in history[:5]],
                    "latest": tick_record(history[-1]) if history else None,
                }
            except Exception as exc:
                item["historical_ticks"] = {
                    "retrieved": False,
                    "error": error_record(exc),
                }
            report["instruments"].append(item)

        stop = asyncio.Event()
        collectors: list[asyncio.Task[None]] = []
        streams: list[AsyncIterator[Tick]] = []
        all_ticks = {instrument.symbol: [] for instrument in selected}
        collector_errors: dict[str, dict[str, str]] = {}
        try:
            for instrument in selected:
                stream = adapter.subscribe_ticks(instrument.symbol)
                streams.append(stream)
                collectors.append(
                    asyncio.create_task(
                        collect_ticks(stream, stop, all_ticks[instrument.symbol]),
                        name=f"deriv-live-validation-{instrument.symbol}",
                    )
                )
            await asyncio.sleep(args.duration_seconds)
        finally:
            stop.set()
            for task in collectors:
                if not task.done():
                    task.cancel()
            if collectors:
                results = await asyncio.gather(*collectors, return_exceptions=True)
                for instrument, result in zip(selected, results, strict=True):
                    if isinstance(result, Exception) and not isinstance(
                        result, asyncio.CancelledError
                    ):
                        collector_errors[instrument.symbol] = error_record(result)
            for stream in streams:
                await stream.aclose()

        for instrument in selected:
            ticks = all_ticks[instrument.symbol]
            report["stream_observations"][instrument.symbol] = summarize_ticks(ticks)
        report["stream_errors"] = collector_errors
        report["checks"]["live_tick_retrieval"] = {
            "passed": (
                all(bool(values) for values in all_ticks.values())
                and not collector_errors
            ),
            "total_ticks_received": sum(len(values) for values in all_ticks.values()),
            "symbols_with_ticks": [symbol for symbol, values in all_ticks.items() if values],
            "selected_symbol_count": len(selected),
            "collector_errors": collector_errors,
        }

        # A controlled close followed by a fresh handshake and new subscription.
        reconnect_symbol = selected[0].symbol
        await adapter.close()
        reconnect_result: dict[str, Any] = {
            "disconnect_initiated_at": iso(utc_now()),
            "disconnect_method": "client_initiated_adapter_close",
            "symbol": reconnect_symbol,
        }
        try:
            await adapter.connect()
            reconnected_status = await adapter.get_feed_status()
            reconnect_result["websocket_reconnected"] = (
                reconnected_status.state.value == "connected"
            )
            reconnect_result["reconnected_at"] = iso(reconnected_status.connected_at)
            restored_stream = adapter.subscribe_ticks(reconnect_symbol)
            restored_tick = await asyncio.wait_for(anext(restored_stream), timeout=20)
            reconnect_result["subscription_restored"] = True
            reconnect_result["restored_tick"] = tick_record(restored_tick)
            await restored_stream.aclose()
        except Exception as exc:
            reconnect_result["subscription_restored"] = False
            reconnect_result["error"] = error_record(exc)
            restored_tick = None
        report["controlled_reconnect"] = reconnect_result
        report["checks"]["disconnect_reconnect_subscription_restoration"] = {
            "passed": bool(
                reconnect_result.get("websocket_reconnected")
                and reconnect_result.get("subscription_restored")
            ),
            "disconnect_method": reconnect_result["disconnect_method"],
        }

        # Validate the production FeedMonitor using an actual tick received above.
        stale_result: dict[str, Any] = {
            "stale_after_seconds": args.stale_after_seconds,
            "source": "actual Deriv live tick from restored subscription",
        }
        if restored_tick is not None:
            monitor = FeedMonitor("deriv", stale_after_seconds=args.stale_after_seconds)
            monitor.mark_connected()
            accepted = monitor.record_tick(restored_tick)
            stale_result["actual_tick_accepted"] = accepted
            stale_result["tick"] = tick_record(restored_tick)
            await adapter.close()
            await asyncio.sleep(args.stale_after_seconds + 0.25)
            snapshot = monitor.snapshot()
            stale_result["observed_stale"] = snapshot.stale
            stale_result["checked_at"] = iso(utc_now())
        else:
            stale_result["actual_tick_accepted"] = False
            stale_result["observed_stale"] = False
            stale_result["error"] = "No restored live tick was available for freshness validation."
        report["stale_feed_validation"] = stale_result
        report["checks"]["stale_feed_detection"] = bool(
            stale_result["actual_tick_accepted"] and stale_result["observed_stale"]
        )
    except Exception as exc:
        report["fatal_error"] = error_record(exc)
        report["passed"] = False
    finally:
        await adapter.close()

    report["finished_at"] = iso(utc_now())
    check_values = [
        value if isinstance(value, bool) else bool(value.get("passed"))
        for value in report["checks"].values()
    ]
    # Contract/history retrieval is mandatory for every selected instrument.
    instrument_checks = instrument_validation_passed(
        len(selected), report["instruments"]
    )
    report["checks"]["selected_instrument_capabilities_and_history"] = {
        "passed": instrument_checks,
        "selected_count": len(selected),
    }
    report["passed"] = (
        "fatal_error" not in report
        and bool(check_values)
        and bool(selected)
        and all(check_values)
        and instrument_checks
    )
    return report


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Opt-in live validation against Deriv public read-only market data."
    )
    parser.add_argument("--duration-seconds", type=int, default=45)
    parser.add_argument("--symbol-limit", type=int, default=3)
    parser.add_argument("--symbols", type=lambda value: [
        symbol.strip() for symbol in value.split(",") if symbol.strip()
    ], default=[])
    parser.add_argument("--stale-after-seconds", type=float, default=3.0)
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("artifacts/deriv-live-validation.json"),
    )
    args = parser.parse_args()
    if not 15 <= args.duration_seconds <= 300:
        parser.error("--duration-seconds must be between 15 and 300.")
    if not 1 <= args.symbol_limit <= 10:
        parser.error("--symbol-limit must be between 1 and 10.")
    if not 0.5 <= args.stale_after_seconds <= 60:
        parser.error("--stale-after-seconds must be between 0.5 and 60.")
    if args.symbols and len(args.symbols) > 10:
        parser.error("--symbols accepts at most 10 comma-separated symbols.")
    if len(set(args.symbols)) != len(args.symbols):
        parser.error("--symbols must not contain duplicates.")
    return args


async def main() -> int:
    args = parse_args()
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    try:
        report = await run_validation(args)
    except Exception as exc:
        report = {
            "schema_version": 1,
            "validation": "deriv_public_market_data",
            "started_at": None,
            "finished_at": iso(utc_now()),
            "passed": False,
            "fatal_error": error_record(exc),
            "authentication": "none — public market-data endpoint",
            "execution_scope": "read-only; no proposals, account calls or orders",
        }
        LOGGER.exception("Deriv public validation failed")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps({
        "passed": report.get("passed", False),
        "report": str(args.output),
        "checks": report.get("checks", {}),
        "fatal_error": report.get("fatal_error"),
    }, indent=2))
    return 0 if report.get("passed") else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
