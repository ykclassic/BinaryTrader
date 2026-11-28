"""Provider-neutral asynchronous market-data adapter protocol."""
from collections.abc import AsyncIterator, Sequence
from datetime import datetime
from typing import Protocol, runtime_checkable

from app.domain.models import BrokerMetadata, ContractCapability, FeedStatus, Instrument, Tick


@runtime_checkable
class MarketDataAdapter(Protocol):
    """Read-only market-data contract implemented by each provider adapter."""

    @property
    def metadata(self) -> BrokerMetadata:
        """Provider identity, API version and supported environment metadata."""
        ...

    async def connect(self) -> None:
        """Establish the provider's public market-data connection."""
        ...

    async def close(self) -> None:
        """Close connections and release subscriptions."""
        ...

    async def get_feed_status(self) -> FeedStatus:
        """Return normalized connection and feed-health information."""
        ...

    async def list_active_instruments(self) -> Sequence[Instrument]:
        """Return the provider's currently active instruments."""
        ...

    async def get_contract_capabilities(self, symbol: str) -> Sequence[ContractCapability]:
        """Return capabilities for one exact symbol; never generalize across symbols."""
        ...

    async def get_historical_ticks(
        self, symbol: str, *, start: datetime | None = None, count: int = 100
    ) -> Sequence[Tick]:
        """Return normalized historical ticks for a symbol."""
        ...

    def subscribe_ticks(self, symbol: str) -> AsyncIterator[Tick]:
        """Yield normalized live ticks until cancelled or the stream fails."""
        ...
