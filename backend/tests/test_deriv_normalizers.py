"""Unit tests for Deriv payload normalization and provider error mapping."""
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from app.brokers.deriv.normalizers import (
    normalize_contract_capability,
    normalize_error,
    normalize_history,
    normalize_instrument,
    normalize_tick,
)
from app.domain.errors import BrokerAdapterError


@pytest.mark.parametrize(
    ("payload", "expected_name"),
    [
        (
            {
                "underlying_symbol": "1HZ100V",
                "underlying_symbol_name": "Volatility 100 Index",
                "market": "synthetic_index",
                "is_trading_suspended": 0,
            },
            "Volatility 100 Index",
        ),
        (
            {
                "symbol": "1HZ100V",
                "display_name": "Volatility 100 Index",
                "market_display_name": "Derived",
                "is_trading_suspended": 0,
            },
            "Volatility 100 Index",
        ),
    ],
)
def test_active_symbol_normalization_supports_current_and_legacy_schemas(
    payload: dict[str, object], expected_name: str
) -> None:
    instrument = normalize_instrument(payload)
    assert instrument.provider == "deriv"
    assert instrument.symbol == "1HZ100V"
    assert instrument.display_name == expected_name
    assert instrument.is_active


@pytest.mark.parametrize("payload", [{}, {"underlying_symbol": ""}, {"symbol": None}])
def test_active_symbol_normalization_rejects_missing_symbol(
    payload: dict[str, object],
) -> None:
    with pytest.raises(ValueError, match="underlying_symbol"):
        normalize_instrument(payload)


def test_contract_normalization_does_not_infer_expiry() -> None:
    capability = normalize_contract_capability({"contract_type": "CALL"}, "1HZ100V")
    assert capability.contract_type == "call"
    assert capability.expiry_seconds is None


def test_tick_normalization_preserves_decimal_and_utc() -> None:
    received = datetime(2026, 1, 1, 0, 0, 2, tzinfo=UTC)
    tick = normalize_tick(
        {"symbol": "1HZ100V", "quote": "123.4500", "epoch": 1767225600}, received
    )
    assert tick.quote == Decimal("123.4500")
    assert tick.provider_timestamp.tzinfo == UTC
    assert tick.received_at == received


def test_tick_rejects_non_positive_and_non_finite_quotes() -> None:
    for quote in ("0", "-1", "NaN", "Infinity"):
        with pytest.raises(ValueError):
            normalize_tick({"symbol": "X", "quote": quote, "epoch": 1})


def test_history_rejects_mismatched_arrays() -> None:
    with pytest.raises(ValueError):
        normalize_history({"prices": ["1"], "times": []}, "X")


def test_history_maps_parallel_arrays() -> None:
    ticks = normalize_history(
        {"prices": ["1.1", "1.2"], "times": [1767225600, 1767225601]}, "X"
    )
    assert [tick.quote for tick in ticks] == [Decimal("1.1"), Decimal("1.2")]


@pytest.mark.parametrize(
    ("code", "retryable"),
    [("RateLimit", True), ("ServerError", True), ("InvalidSymbol", False)],
)
def test_provider_error_normalization(code: str, retryable: bool) -> None:
    error = normalize_error({"error": {"code": code, "message": "provider detail"}})
    assert isinstance(error, BrokerAdapterError)
    assert error.error.provider == "deriv"
    assert error.error.code == code
    assert error.error.retryable is retryable


def test_instrument_normalizer_handles_string_zero_flags() -> None:
    instrument = normalize_instrument(
        {"symbol": "R_100", "is_trading_suspended": "0", "is_trading_available": "1"}
    )
    assert instrument.is_active


def test_instrument_normalizer_rejects_unknown_boolean_encoding() -> None:
    with pytest.raises(ValueError):
        normalize_instrument({"symbol": "R_100", "is_trading_suspended": "unknown"})
