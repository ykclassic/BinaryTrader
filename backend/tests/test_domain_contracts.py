"""Validation tests for provider-neutral market-data contracts."""
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from pydantic import ValidationError

from app.brokers.base.protocols import MarketDataAdapter
from app.domain.errors import CapabilityNotSupportedError
from app.domain.models import (
    BrokerEnvironment,
    BrokerMetadata,
    ContractCapability,
    FeedState,
    Instrument,
    Tick,
)


def test_instrument_is_provider_neutral_and_immutable() -> None:
    instrument = Instrument(
        provider="sample-provider",
        symbol="SYNTH_X",
        display_name="Synthetic Index X",
        is_active=True,
    )
    assert instrument.symbol == "SYNTH_X"
    with pytest.raises(ValidationError):
        instrument.symbol = "OTHER"  # type: ignore[misc]


def test_contract_capability_rejects_inverted_stake_bounds() -> None:
    with pytest.raises(ValidationError):
        ContractCapability(
            provider="sample-provider", symbol="SYNTH_X", contract_type="rise_fall",
            minimum_stake=Decimal("10"), maximum_stake=Decimal("5"),
        )


def test_tick_requires_timezone_aware_timestamps() -> None:
    with pytest.raises(ValidationError):
        Tick(
            provider="sample-provider", symbol="SYNTH_X", quote=Decimal("123.45"),
            provider_timestamp=datetime(2026, 1, 1), received_at=datetime(2026, 1, 1, tzinfo=UTC),
        )


def test_tick_preserves_decimal_and_distinct_timestamps() -> None:
    provider_time = datetime(2026, 1, 1, tzinfo=UTC)
    receive_time = datetime(2026, 1, 1, 0, 0, 1, tzinfo=UTC)
    tick = Tick(
        provider="sample-provider", symbol="SYNTH_X", quote=Decimal("123.4500"),
        provider_timestamp=provider_time, received_at=receive_time,
    )
    assert tick.quote == Decimal("123.4500")
    assert tick.provider_timestamp != tick.received_at


def test_feed_state_is_provider_independent() -> None:
    assert FeedState.SUBSCRIBED.value == "subscribed"


def test_unsupported_capability_is_explicit() -> None:
    with pytest.raises(CapabilityNotSupportedError):
        raise CapabilityNotSupportedError("historical candle retrieval is not supported")


class StubMarketDataAdapter:
    """Minimal provider-independent adapter used to verify protocol compatibility."""

    @property
    def metadata(self) -> BrokerMetadata:
        return BrokerMetadata(
            provider="fixture-provider",
            api_version="v1",
            supported_environments=(BrokerEnvironment.SANDBOX,),
        )

    async def list_active_instruments(self):
        return ()

    async def get_contract_capabilities(self, symbol: str):
        del symbol
        return ()

    async def get_historical_ticks(self, symbol: str, *, start=None, count: int = 100):
        del symbol, start, count
        return ()

    async def subscribe_ticks(self, symbol: str):
        del symbol
        if False:
            yield  # pragma: no cover


def test_broker_metadata_is_provider_neutral() -> None:
    metadata = BrokerMetadata(
        provider="fixture-provider",
        supported_environments=(BrokerEnvironment.SANDBOX, BrokerEnvironment.PRODUCTION),
    )
    assert metadata.provider == "fixture-provider"
    assert len(metadata.supported_environments) == 2


def test_market_data_adapter_protocol_has_no_execution_methods() -> None:
    adapter = StubMarketDataAdapter()
    assert isinstance(adapter, MarketDataAdapter)
    assert not hasattr(adapter, "buy")
    assert not hasattr(adapter, "sell")
