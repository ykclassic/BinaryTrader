"""Discovery refresh must not mutate the independent live-feed state."""
import pytest

from app.domain.models import FeedState
from app.services.market_data import MarketDataService
from tests.fixtures.adapter_contract import ContractFixtureAdapter


@pytest.mark.asyncio
async def test_catalogue_refresh_does_not_mark_healthy_feed_connecting_or_connected() -> None:
    service = MarketDataService(ContractFixtureAdapter())
    service.monitor.mark_subscribed(1)

    instruments = await service.list_instruments(refresh=True)

    assert instruments
    assert service.monitor.snapshot().state == FeedState.SUBSCRIBED
    assert service.monitor.snapshot().active_subscriptions == 1


@pytest.mark.asyncio
async def test_catalogue_refresh_failure_does_not_mark_live_feed_degraded() -> None:
    class BrokenDiscoveryAdapter(ContractFixtureAdapter):
        async def list_active_instruments(self):
            raise OSError("discovery unavailable")

    service = MarketDataService(BrokenDiscoveryAdapter())
    service.monitor.mark_subscribed(1)

    with pytest.raises(OSError, match="discovery unavailable"):
        await service.list_instruments(refresh=True)

    assert service.monitor.snapshot().state == FeedState.SUBSCRIBED
    assert service.monitor.snapshot().active_subscriptions == 1
