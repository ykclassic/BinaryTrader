"""Validated application settings."""
from functools import lru_cache
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime configuration loaded from environment variables."""

    model_config = SettingsConfigDict(
        env_prefix="BT_", env_file=".env", env_file_encoding="utf-8", extra="ignore", frozen=True
    )

    environment: Literal["development", "test", "staging", "production"] = "development"
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    api_prefix: str = Field(
        default="/api/v1", pattern=r"^/(?:[a-zA-Z0-9_-]+/)*[a-zA-Z0-9_-]+$"
    )
    allowed_origins: tuple[str, ...] = ()
    request_id_header: str = Field(
        default="X-Request-ID", min_length=1, max_length=64, pattern=r"^[A-Za-z0-9-]+$"
    )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached immutable settings for the process."""
    return Settings()
