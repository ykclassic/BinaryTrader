"""Feed freshness and out-of-order tick handling tests."""
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from app.domain.models import FeedState, Tick
from app.services.feed_monitor import FeedMonitor


def make_tick(source_time: datetime, received_time: datetime) -> Tick:
    return Tick(
        provider="fixture",
        symbol="TEST",
        quote=Decimal("1.23"),
        provider_timestamp=source_time,
        received_at=received_time,
    )


def test_feed_is_stale_before_first_tick() -> None:
    monitor = FeedMonitor("fixture", stale_after_seconds=2)
    assert monitor.snapshot().stale


def test_feed_becomes_fresh_after_valid_tick_then_stale() -> None:
    monitor = FeedMonitor("fixture", stale_after_seconds=2)
    base = datetime(2026, 1, 1, tzinfo=UTC)
    monitor.record_tick(make_tick(base, base))
    assert not monitor.snapshot(base + timedelta(seconds=1)).stale
    assert monitor.snapshot(base + timedelta(seconds=3)).stale


def test_out_of_order_provider_tick_is_rejected() -> None:
    monitor = FeedMonitor("fixture")
    base = datetime(2026, 1, 1, tzinfo=UTC)
    assert monitor.record_tick(make_tick(base + timedelta(seconds=2), base))
    assert not monitor.record_tick(make_tick(base + timedelta(seconds=1), base))
    assert monitor.last_provider_timestamp["TEST"] == base + timedelta(seconds=2)


def test_feed_state_transitions_and_reconnect_count() -> None:
    monitor = FeedMonitor("fixture")
    monitor.mark_connecting()
    monitor.mark_connected()
    monitor.mark_subscribed(1)
    monitor.mark_reconnecting()
    assert monitor.state == FeedState.RECONNECTING
    assert monitor.reconnect_count == 1


def test_monitor_rejects_naive_snapshot_time() -> None:
    with pytest.raises(ValueError):
        FeedMonitor("fixture").snapshot(datetime(2026, 1, 1))

def test_out_of_order_tick_returns_persistable_quality_issue() -> None:
    monitor = FeedMonitor("fixture")
    base = datetime(2026, 1, 1, tzinfo=UTC)
    assert monitor.record_tick(make_tick(base + timedelta(seconds=2), base))
    accepted, issue = monitor.evaluate_tick(
        make_tick(base + timedelta(seconds=1), base + timedelta(seconds=1))
    )
    assert not accepted
    assert issue is not None
    assert issue.event_type == "out_of_order_tick"
    assert issue.severity == "warning"
    assert issue.details["reason"] == "provider_timestamp_regression"
    assert monitor.last_provider_timestamp["TEST"] == base + timedelta(seconds=2)
