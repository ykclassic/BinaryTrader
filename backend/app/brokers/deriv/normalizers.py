"""Translate Deriv WebSocket payloads into provider-neutral domain models."""
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from app.domain.errors import BrokerAdapterError
from app.domain.models import BrokerError, ContractCapability, Instrument, Tick

_RETRYABLE_CODES = {
    "RateLimit",
    "RateLimitExceeded",
    "ServerError",
    "InternalServerError",
    "ConnectionError",
    "Timeout",
}


def normalize_error(payload: dict[str, Any]) -> BrokerAdapterError:
    """Normalize a Deriv error object without exposing raw provider payloads."""
    error_data = payload.get("error")
    if not isinstance(error_data, dict):
        error_data = {}
    raw_code = error_data.get("code")
    code = str(raw_code) if raw_code else "UNKNOWN_PROVIDER_ERROR"
    raw_message = error_data.get("message")
    message = str(raw_message) if raw_message else "The market-data provider returned an error."
    return BrokerAdapterError(
        BrokerError(
            provider="deriv",
            code=code[:128],
            message=message[:500],
            retryable=code in _RETRYABLE_CODES,
        )
    )


def _required_text(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"Deriv response is missing a valid {field}.")
    return value.strip()


def _provider_bool(value: Any, default: bool) -> bool:
    """Parse common boolean encodings without treating the string '0' as true."""
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value != 0
    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized in {"1", "true", "yes"}:
            return True
        if normalized in {"0", "false", "no", ""}:
            return False
    raise ValueError("Deriv response contains an invalid boolean field.")


def normalize_instrument(raw: dict[str, Any]) -> Instrument:
    """Normalize one active-symbol record."""
    # Current Deriv schema uses underlying_symbol; retain legacy aliases.
    symbol = _required_text(
        raw.get("underlying_symbol") or raw.get("symbol"),
        "underlying_symbol (or legacy symbol)",
    )
    display_name = raw.get("underlying_symbol_name") or raw.get("display_name") or symbol
    market = raw.get("market_display_name") or raw.get("market")
    quote_currency = raw.get("currency")
    suspended = raw.get("is_trading_suspended", False)
    available = raw.get("is_trading_available", True)
    return Instrument(
        provider="deriv",
        symbol=symbol,
        display_name=_required_text(display_name, "display_name"),
        market=market if isinstance(market, str) and market else None,
        is_active=not _provider_bool(suspended, False) and _provider_bool(available, True),
        quote_currency=quote_currency if isinstance(quote_currency, str) else None,
    )


def normalize_contract_capability(raw: dict[str, Any], symbol: str) -> ContractCapability:
    """Normalize a per-symbol contract type without inferring expiry support."""
    contract_type = _required_text(raw.get("contract_type"), "contract_type")
    return ContractCapability(
        provider="deriv",
        symbol=symbol,
        contract_type=contract_type.lower(),
        expiry_seconds=None,
        minimum_stake=None,
        maximum_stake=None,
        currency=None,
    )


def normalize_tick(raw: dict[str, Any], received_at: datetime | None = None) -> Tick:
    """Normalize a Deriv tick; source epoch and local receive time stay distinct."""
    symbol = _required_text(raw.get("symbol"), "symbol")
    try:
        quote = Decimal(str(raw["quote"]))
        epoch = int(raw["epoch"])
    except (KeyError, TypeError, ValueError, InvalidOperation) as exc:
        raise ValueError("Deriv tick has invalid quote or epoch fields.") from exc
    if not quote.is_finite() or quote <= 0:
        raise ValueError("Deriv tick quote must be a finite positive decimal.")
    return Tick(
        provider="deriv",
        symbol=symbol,
        quote=quote,
        provider_timestamp=datetime.fromtimestamp(epoch, tz=UTC),
        received_at=received_at or datetime.now(UTC),
        sequence=None,
    )


def normalize_history(
    raw: dict[str, Any], symbol: str, received_at: datetime | None = None
) -> tuple[Tick, ...]:
    """Normalize parallel history price/time arrays, rejecting mismatched data."""
    prices = raw.get("prices")
    times = raw.get("times")
    if not isinstance(prices, list) or not isinstance(times, list) or len(prices) != len(times):
        raise ValueError("Deriv history response contains mismatched price/time arrays.")
    observed_at = received_at or datetime.now(UTC)
    return tuple(
        normalize_tick({"symbol": symbol, "quote": price, "epoch": epoch}, observed_at)
        for price, epoch in zip(prices, times, strict=True)
    )
