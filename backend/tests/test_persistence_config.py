"""Opt-in persistence configuration validation."""
import pytest
from pydantic import SecretStr, ValidationError

from app.core.config import Settings


def test_persistence_requires_database_market_data_and_watch_symbols() -> None:
    with pytest.raises(ValidationError, match="Market persistence requires"):
        Settings(market_persistence_enabled=True)

    with pytest.raises(ValidationError, match="BT_DATABASE_URL is required"):
        Settings(market_data_enabled=True, market_persistence_enabled=True)

    with pytest.raises(ValidationError, match="BT_MARKET_WATCH_SYMBOLS"):
        Settings(
            market_data_enabled=True,
            market_persistence_enabled=True,
            database_url=SecretStr(
                "postgresql://app:secret@db.example/db?sslmode=require"
            ),
        )


def test_persistence_accepts_explicit_secure_configuration() -> None:
    settings = Settings(
        market_data_enabled=True,
        market_persistence_enabled=True,
        market_watch_symbols=("1HZ100V",),
        database_url=SecretStr(
            "postgresql://app:secret@db.example/db?sslmode=require"
        ),
    )
    assert settings.market_persistence_enabled is True
    assert settings.database_pool_min_size == 1
    assert settings.database_pool_max_size == 3


def test_database_pool_bounds_are_validated() -> None:
    with pytest.raises(ValidationError, match="database_pool_max_size"):
        Settings(database_pool_min_size=4, database_pool_max_size=2)


def test_catalogue_refresh_interval_is_configurable_and_bounded() -> None:
    settings = Settings(market_catalogue_refresh_seconds=120)
    assert settings.market_catalogue_refresh_seconds == 120

    with pytest.raises(ValidationError):
        Settings(market_catalogue_refresh_seconds=0)

    with pytest.raises(ValidationError):
        Settings(market_catalogue_refresh_seconds=86401)
