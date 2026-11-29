"""Validated application settings."""
from functools import lru_cache
from ipaddress import ip_network
from typing import Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

DEFAULT_DERIV_WS_URL = "wss://api.derivws.com/trading/v1/options/ws/public"


class Settings(BaseSettings):
    """Runtime configuration loaded from environment variables."""

    model_config = SettingsConfigDict(
        env_prefix="BT_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        frozen=True,
    )

    environment: Literal["development", "test", "staging", "production"] = "development"
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    api_prefix: str = Field(
        default="/api/v1", pattern=r"^/(?:[a-zA-Z0-9_-]+/)*[a-zA-Z0-9_-]+$"
    )
    allowed_origins: tuple[str, ...] = ()
    # Only configured proxy networks may supply X-Forwarded-For.
    trusted_proxy_hosts: tuple[str, ...] = ()

    @field_validator("trusted_proxy_hosts")
    @classmethod
    def validate_trusted_proxy_hosts(cls, values: tuple[str, ...]) -> tuple[str, ...]:
        for value in values:
            ip_network(value, strict=False)
        return values

    request_id_header: str = Field(
        default="X-Request-ID", min_length=1, max_length=64, pattern=r"^[A-Za-z0-9-]+$"
    )
    market_data_enabled: bool = False
    deriv_public_ws_url: str = Field(default=DEFAULT_DERIV_WS_URL, min_length=1)
    market_stale_after_seconds: float = Field(default=3.0, gt=0, le=300)
    market_reconnect_initial_seconds: float = Field(default=1.0, gt=0, le=60)
    market_reconnect_max_seconds: float = Field(default=30.0, gt=0, le=300)
    market_watch_symbols: tuple[str, ...] = ()


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached immutable settings for the process."""
    return Settings()
