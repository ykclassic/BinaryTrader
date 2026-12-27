"""Provider-neutral feed freshness and connection-state monitor."""
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from app.domain.models import FeedState, FeedStatus, Tick


@dataclass(frozen=True)
class TickQualityIssue:
    """A bounded, non-sensitive data-quality event derived from a normalized tick."""

    event_type: str
    severity: str
    details: dict[str, str]


class FeedMonitor:
    """Track feed health and reject source-time regressions per instrument."""

    def __init__(self, provider: str, stale_after_seconds: float = 3.0) -> None:
        if stale_after_seconds <= 0:
            raise ValueError("stale_after_seconds must be positive.")
        self.provider = provider
        self.stale_after = timedelta(seconds=stale_after_seconds)
        self.state = FeedState.STOPPED
        self.connected_at: datetime | None = None
        self.last_message_at: datetime | None = None
        self.last_valid_tick_at: datetime | None = None
        self.reconnect_count = 0
        self.active_subscriptions = 0
        self.last_provider_timestamp: dict[str, datetime] = {}

    def mark_connecting(self) -> None:
        self.state = FeedState.CONNECTING

    def mark_connected(self) -> None:
        self.state = FeedState.CONNECTED
        self.connected_at = datetime.now(UTC)

    def mark_subscribed(self, count: int) -> None:
        self.state = FeedState.SUBSCRIBED
        self.active_subscriptions = count

    def mark_stream_recovered(self) -> None:
        """Restore feed state after an accepted tick proves the stream is healthy."""
        self.state = FeedState.SUBSCRIBED

    def mark_reconnecting(self) -> None:
        self.state = FeedState.RECONNECTING
        self.reconnect_count += 1

    def mark_degraded(self) -> None:
        self.state = FeedState.DEGRADED

    def evaluate_tick(self, tick: Tick) -> tuple[bool, TickQualityIssue | None]:
        """Accept in-order ticks and describe timestamp regressions for persistence."""
        previous = self.last_provider_timestamp.get(tick.symbol)
        if previous is not None and tick.provider_timestamp < previous:
            return (
                False,
                TickQualityIssue(
                    event_type="out_of_order_tick",
                    severity="warning",
                    details={
                        "symbol": tick.symbol,
                        "reason": "provider_timestamp_regression",
                        "previous_provider_timestamp": previous.isoformat(),
                        "received_provider_timestamp": tick.provider_timestamp.isoformat(),
                    },
                ),
            )
        self.last_provider_timestamp[tick.symbol] = tick.provider_timestamp
        self.last_message_at = tick.received_at
        self.last_valid_tick_at = tick.received_at
        return True, None

    def record_tick(self, tick: Tick) -> bool:
        """Record a valid in-order tick; retain the bool compatibility contract."""
        accepted, _issue = self.evaluate_tick(tick)
        return accepted

    def snapshot(self, now: datetime | None = None) -> FeedStatus:
        observed_now = now or datetime.now(UTC)
        if observed_now.tzinfo is None or observed_now.utcoffset() is None:
            raise ValueError("now must be timezone-aware.")
        age = observed_now - self.last_valid_tick_at if self.last_valid_tick_at else None
        stale = age is None or age > self.stale_after or age < timedelta(0)
        return FeedStatus(
            provider=self.provider,
            state=self.state,
            connected_at=self.connected_at,
            last_message_at=self.last_message_at,
            last_valid_tick_at=self.last_valid_tick_at,
            reconnect_count=self.reconnect_count,
            active_subscriptions=self.active_subscriptions,
            stale=stale,
        )
