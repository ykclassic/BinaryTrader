"""Unit tests for deterministic calculations in the opt-in live validation runner."""
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from app.domain.models import Instrument, Tick
from scripts.validate_deriv_public_feed import (
    choose_instruments,
    instrument_validation_passed,
    percentile,
    summarize_ticks,
)


def make_tick(received_offset_ms: int, provider_offset_ms: int) -> Tick:
    base = datetime(2026, 11, 28, tzinfo=UTC)
    return Tick(
        provider="deriv",
        symbol="R_100",
        quote=Decimal("123.45"),
        provider_timestamp=base + timedelta(milliseconds=provider_offset_ms),
        received_at=base + timedelta(milliseconds=received_offset_ms),
    )


def test_percentile_uses_nearest_rank() -> None:
    assert percentile([10.0, 20.0, 30.0, 40.0], 0.50) == 20.0
    assert percentile([10.0, 20.0, 30.0, 40.0], 0.95) == 40.0
    assert percentile([], 0.95) is None


def test_summarize_ticks_reports_receive_cadence_and_timestamp_delta() -> None:
    summary = summarize_ticks(
        [make_tick(100, 0), make_tick(1100, 1000), make_tick(3100, 2000)]
    )
    assert summary["tick_count"] == 3
    assert summary["receive_interval_ms"]["median"] == 1500.0
    assert summary["receive_interval_ms"]["p95"] == 2000.0
    assert summary["provider_to_receive_delta_ms"]["negative_sample_count"] == 0


def test_summarize_ticks_handles_empty_observation_window() -> None:
    summary = summarize_ticks([])
    assert summary["tick_count"] == 0
    assert summary["receive_interval_ms"]["p50"] is None


def test_choose_instruments_uses_only_active_provider_discovery() -> None:
    active = Instrument(
        provider="deriv", symbol="R_100", display_name="Volatility 100 Index",
        is_active=True, market="synthetic",
    )
    inactive = Instrument(
        provider="deriv", symbol="OLD", display_name="Inactive",
        is_active=False, market="synthetic",
    )
    assert choose_instruments((active, inactive), [], 2) == [active]


def test_choose_instruments_rejects_unknown_or_inactive_explicit_symbol() -> None:
    inactive = Instrument(
        provider="deriv", symbol="OLD", display_name="Inactive",
        is_active=False, market="synthetic",
    )
    try:
        choose_instruments((inactive,), ["OLD"], 1)
    except ValueError as exc:
        assert "not returned as active" in str(exc)
    else:
        raise AssertionError("Expected inactive symbol to be rejected.")



def test_zero_selected_instruments_never_pass_validation() -> None:
    assert not instrument_validation_passed(0, [])


def test_instrument_validation_requires_evidence_for_every_selected_symbol() -> None:
    complete = [
        {"contract_capabilities": {"retrieved": True}, "historical_ticks": {"retrieved": True}},
        {"contract_capabilities": {"retrieved": True}, "historical_ticks": {"retrieved": True}},
    ]
    assert instrument_validation_passed(2, complete)
    assert not instrument_validation_passed(2, complete[:1])
    incomplete = [
        {"contract_capabilities": {"retrieved": False}, "historical_ticks": {"retrieved": True}},
    ]
    assert not instrument_validation_passed(1, incomplete)
