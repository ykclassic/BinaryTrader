"""Pytest fixtures for backend tests."""
import pytest

from app.brokers.base.protocols import MarketDataAdapter
from tests.fixtures.adapter_contract import ContractFixtureAdapter


@pytest.fixture
def contract_adapter() -> MarketDataAdapter:
    adapter = ContractFixtureAdapter()
    assert isinstance(adapter, MarketDataAdapter)
    return adapter
