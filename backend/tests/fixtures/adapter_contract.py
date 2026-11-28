"""Shared behavioral contract fixture for any MarketDataAdapter implementation."""
from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime
from decimal import Decimal

from app.domain.models import (
    BrokerEnvironment,
    BrokerMetadata,
    ContractCapability,
    FeedState,
    FeedStatus,
    Instrument,
    Tick,
)


class ContractFixtureAdapter:
    """Deterministic adapter fixture with no network or provider dependencies."""

    @property
    def metadata(self) -> BrokerMetadata:
        return BrokerMetadata(
            provider="fixture",
            api_version="test-v1",
            supported_environments=(BrokerEnvironment.SANDBOX,),
        )

    async def connect(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def get_feed_status(self) -> FeedStatus:
        return FeedStatus(provider="fixture", state=FeedState.CONNECTED, stale=True)

    async def list_active_instruments(self) -> Sequence[Instrument]:
        return (
            Instrument(
                provider="fixture",
                symbol="TEST_SYMBOL",
                display_name="Test Symbol",
                is_active=True,
            ),
        )

    async def get_contract_capabilities(self, symbol: str) -> Sequence[ContractCapability]:
        del symbol
        return ()

    async def get_historical_ticks(
        self, symbol: str, *, start: datetime | None = None, count: int = 100
    ) -> Sequence[Tick]:
        del symbol, start, count
        return ()

    def subscribe_ticks(self, symbol: str) -> AsyncIterator[Tick]:
        async def stream() -> AsyncIterator[Tick]:
            yield Tick(
                provider="fixture",
                symbol=symbol,
                quote=Decimal("1.25"),
                provider_timestamp=datetime(2026, 1, 1, tzinfo=UTC),
                received_at=datetime(2026, 1, 1, tzinfo=UTC),
            )

        return stream()
