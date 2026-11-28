"""Normalized provider-neutral market-data models."""
from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

NonEmptyString = Annotated[str, Field(min_length=1, max_length=128)]
PositiveDecimal = Annotated[Decimal, Field(gt=Decimal("0"))]
PositiveInt = Annotated[int, Field(gt=0)]


class DomainModel(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class BrokerEnvironment(StrEnum):
    SANDBOX = "sandbox"
    PRODUCTION = "production"


class BrokerMetadata(DomainModel):
    provider: NonEmptyString
    api_version: NonEmptyString | None = None
    supported_environments: tuple[BrokerEnvironment, ...] = Field(min_length=1)


class FeedState(StrEnum):
    STOPPED = "stopped"
    CONNECTING = "connecting"
    CONNECTED = "connected"
    SUBSCRIBED = "subscribed"
    RECONNECTING = "reconnecting"
    DEGRADED = "degraded"


class Instrument(DomainModel):
    provider: NonEmptyString
    symbol: NonEmptyString
    display_name: NonEmptyString
    market: NonEmptyString | None = None
    is_active: bool
    quote_currency: NonEmptyString | None = None


class ContractCapability(DomainModel):
    provider: NonEmptyString
    symbol: NonEmptyString
    contract_type: NonEmptyString
    expiry_seconds: PositiveInt | None = None
    minimum_stake: PositiveDecimal | None = None
    maximum_stake: PositiveDecimal | None = None
    currency: NonEmptyString | None = None

    @model_validator(mode="after")
    def validate_stake_bounds(self) -> "ContractCapability":
        if (
            self.minimum_stake is not None
            and self.maximum_stake is not None
            and self.maximum_stake < self.minimum_stake
        ):
            raise ValueError("maximum_stake must be greater than or equal to minimum_stake")
        return self


class Tick(DomainModel):
    provider: NonEmptyString
    symbol: NonEmptyString
    quote: PositiveDecimal
    provider_timestamp: datetime
    received_at: datetime
    sequence: int | None = None

    @field_validator("provider_timestamp", "received_at")
    @classmethod
    def timestamps_must_be_timezone_aware(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("timestamps must be timezone-aware")
        return value


class FeedStatus(DomainModel):
    provider: NonEmptyString
    state: FeedState
    connected_at: datetime | None = None
    last_message_at: datetime | None = None
    last_valid_tick_at: datetime | None = None
    reconnect_count: int = Field(default=0, ge=0)
    active_subscriptions: int = Field(default=0, ge=0)
    stale: bool


class BrokerError(DomainModel):
    provider: NonEmptyString
    code: NonEmptyString
    message: str
    retryable: bool
