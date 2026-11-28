"""Provider-neutral behavioral contract tests, reusable by each adapter fixture."""
import pytest

from app.brokers.base.protocols import MarketDataAdapter


@pytest.mark.asyncio
async def test_adapter_exposes_provider_metadata(contract_adapter: MarketDataAdapter) -> None:
    assert contract_adapter.metadata.provider
    assert contract_adapter.metadata.supported_environments


@pytest.mark.asyncio
async def test_adapter_discovers_normalized_instruments(
    contract_adapter: MarketDataAdapter,
) -> None:
    instruments = await contract_adapter.list_active_instruments()
    assert instruments
    assert all(item.provider == contract_adapter.metadata.provider for item in instruments)


@pytest.mark.asyncio
async def test_adapter_lifecycle_is_idempotent(contract_adapter: MarketDataAdapter) -> None:
    await contract_adapter.connect()
    await contract_adapter.connect()
    await contract_adapter.close()
    await contract_adapter.close()


@pytest.mark.asyncio
async def test_adapter_streams_provider_neutral_ticks(
    contract_adapter: MarketDataAdapter,
) -> None:
    ticks = [tick async for tick in contract_adapter.subscribe_ticks("TEST_SYMBOL")]
    assert len(ticks) == 1
    assert ticks[0].provider == contract_adapter.metadata.provider
    assert ticks[0].quote.is_finite()
