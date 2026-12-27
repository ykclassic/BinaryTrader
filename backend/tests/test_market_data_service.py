"""Market-data service lifecycle, freshness and reconnect behavior tests."""
import asyncio
from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from app.domain.errors import BrokerAdapterError
from app.domain.models import BrokerError, Instrument, Tick
from app.services.market_data import MarketDataService
from tests.fixtures.adapter_contract import ContractFixtureAdapter


class FailingDiscoveryAdapter(ContractFixtureAdapter):
    async def list_active_instruments(self) -> Sequence[Instrument]:
        raise RuntimeError("fixture discovery failure")


class ReconnectingAdapter(ContractFixtureAdapter):
    def __init__(self) -> None:
        self.closed = asyncio.Event()
        self.subscriptions = 0

    async def close(self) -> None:
        self.closed.set()

    def subscribe_ticks(self, symbol: str) -> AsyncIterator[Tick]:
        async def stream() -> AsyncIterator[Tick]:
            self.subscriptions += 1
            yield Tick(
                provider="fixture",
                symbol=symbol,
                quote=Decimal("1.25"),
                provider_timestamp=datetime(2026, 1, 1, tzinfo=UTC),
                received_at=datetime.now(UTC),
            )
            raise BrokerAdapterError(
                BrokerError(
                    provider="fixture",
                    code="STREAM_DROPPED",
                    message="fixture stream ended",
                    retryable=True,
                )
            )

        return stream()


def test_service_rejects_invalid_reconnect_bounds() -> None:
    with pytest.raises(ValueError):
        MarketDataService(
            ContractFixtureAdapter(),
            reconnect_initial_seconds=2,
            reconnect_max_seconds=1,
        )


@pytest.mark.asyncio
async def test_service_start_discovers_and_caches_instruments() -> None:
    service = MarketDataService(ContractFixtureAdapter())
    await service.start()
    instruments = await service.list_instruments()
    assert instruments[0].symbol == "TEST_SYMBOL"
    status = await service.get_feed_status()
    assert status.state.value == "connected"
    await service.close()


@pytest.mark.asyncio
async def test_service_refreshes_instruments_on_request() -> None:
    service = MarketDataService(ContractFixtureAdapter())
    await service.start()
    instruments = await service.list_instruments(refresh=True)
    assert instruments[0].provider == "fixture"
    await service.close()


@pytest.mark.asyncio
async def test_service_marks_provider_discovery_failure_degraded() -> None:
    service = MarketDataService(FailingDiscoveryAdapter())
    with pytest.raises(RuntimeError):
        await service.start()
    assert (await service.get_feed_status()).state.value == "degraded"
    await service.close()


@pytest.mark.asyncio
async def test_watch_loop_reconnects_after_stream_failure() -> None:
    adapter = ReconnectingAdapter()
    service = MarketDataService(
        adapter,
        reconnect_initial_seconds=0.01,
        reconnect_max_seconds=0.02,
    )
    await service.start()
    service.watch("TEST_SYMBOL")
    await asyncio.wait_for(adapter.closed.wait(), timeout=1)
    assert adapter.subscriptions == 1
    assert service.monitor.reconnect_count >= 1
    await service.close()


@pytest.mark.asyncio
async def test_watch_rejects_symbols_not_discovered_as_active() -> None:
    service = MarketDataService(ContractFixtureAdapter())
    await service.start()
    with pytest.raises(ValueError):
        service.watch("UNKNOWN_SYMBOL")
    await service.close()


@pytest.mark.asyncio
async def test_non_retryable_stream_error_stops_reconnect_loop() -> None:
    class InvalidSymbolAdapter(ContractFixtureAdapter):
        def subscribe_ticks(self, symbol: str) -> AsyncIterator[Tick]:
            del symbol

            async def stream() -> AsyncIterator[Tick]:
                raise BrokerAdapterError(
                    BrokerError(
                        provider="fixture",
                        code="InvalidSymbol",
                        message="unknown symbol",
                        retryable=False,
                    )
                )
                yield  # pragma: no cover

            return stream()

    service = MarketDataService(InvalidSymbolAdapter())
    await service.start()
    service.watch("TEST_SYMBOL")
    await asyncio.wait_for(service._tasks["TEST_SYMBOL"], timeout=1)
    assert service.monitor.state.value == "degraded"
    await service.close()


@pytest.mark.asyncio
async def test_watch_requires_discovery_before_subscription() -> None:
    service = MarketDataService(ContractFixtureAdapter())
    with pytest.raises(RuntimeError):
        service.watch("TEST_SYMBOL")
    await service.close()


@pytest.mark.asyncio
async def test_duplicate_watch_does_not_create_duplicate_task() -> None:
    adapter = ReconnectingAdapter()
    service = MarketDataService(adapter, reconnect_initial_seconds=0.01)
    await service.start()
    service.watch("TEST_SYMBOL")
    first_task = service._tasks["TEST_SYMBOL"]
    service.watch("TEST_SYMBOL")
    assert service._tasks["TEST_SYMBOL"] is first_task
    await service.close()


@pytest.mark.asyncio
async def test_watch_task_cancellation_propagates_cleanly() -> None:
    class BlockingAdapter(ContractFixtureAdapter):
        def subscribe_ticks(self, symbol: str) -> AsyncIterator[Tick]:
            del symbol

            async def stream() -> AsyncIterator[Tick]:
                await asyncio.Event().wait()
                if False:
                    yield  # pragma: no cover

            return stream()

    service = MarketDataService(BlockingAdapter())
    await service.start()
    service.watch("TEST_SYMBOL")
    task = service._tasks["TEST_SYMBOL"]
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await service.close()


@pytest.mark.asyncio
async def test_market_service_persists_discovered_instruments_and_live_ticks() -> None:
    class RecordingPersistence:
        def __init__(self) -> None:
            self.instruments = ()
            self.ticks: list[Tick] = []
            self.tick_received = asyncio.Event()

        async def upsert_instruments(self, instruments: tuple[Instrument, ...]) -> None:
            self.instruments = instruments

        async def persist_tick(self, tick: Tick) -> bool:
            self.ticks.append(tick)
            self.tick_received.set()
            return True

    class StreamingAdapter(ContractFixtureAdapter):
        def subscribe_ticks(self, symbol: str) -> AsyncIterator[Tick]:
            async def stream() -> AsyncIterator[Tick]:
                yield Tick(
                    provider="fixture",
                    symbol=symbol,
                    quote=Decimal("1.25"),
                    provider_timestamp=datetime(2026, 1, 1, tzinfo=UTC),
                    received_at=datetime.now(UTC),
                )
                await asyncio.Event().wait()

            return stream()

    persistence = RecordingPersistence()
    service = MarketDataService(StreamingAdapter(), persistence=persistence)
    await service.start()
    assert persistence.instruments[0].symbol == "TEST_SYMBOL"

    service.watch("TEST_SYMBOL")
    await asyncio.wait_for(persistence.tick_received.wait(), timeout=1)
    assert len(persistence.ticks) == 1
    assert persistence.ticks[0].symbol == "TEST_SYMBOL"
    assert service.accepted_tick_count == 1
    assert service.inserted_tick_count == 1
    await service.close()


@pytest.mark.asyncio
async def test_market_service_stops_watch_when_durable_tick_write_fails() -> None:
    from app.services.postgres_market_data import PersistenceError

    class FailingPersistence:
        async def upsert_instruments(self, instruments: tuple[Instrument, ...]) -> None:
            del instruments

        async def persist_tick(self, tick: Tick) -> bool:
            del tick
            raise PersistenceError("database unavailable")

    class StreamingAdapter(ContractFixtureAdapter):
        def subscribe_ticks(self, symbol: str) -> AsyncIterator[Tick]:
            async def stream() -> AsyncIterator[Tick]:
                yield Tick(
                    provider="fixture",
                    symbol=symbol,
                    quote=Decimal("1.25"),
                    provider_timestamp=datetime(2026, 1, 1, tzinfo=UTC),
                    received_at=datetime.now(UTC),
                )
                await asyncio.Event().wait()

            return stream()

    service = MarketDataService(
        StreamingAdapter(),
        persistence=FailingPersistence(),
    )
    await service.start()
    service.watch("TEST_SYMBOL")
    await asyncio.wait_for(service._tasks["TEST_SYMBOL"], timeout=1)
    assert service.monitor.state.value == "degraded"
    await service.close()


@pytest.mark.asyncio
async def test_refresh_persists_new_instrument_catalogue() -> None:
    class RecordingPersistence:
        def __init__(self) -> None:
            self.calls = 0

        async def upsert_instruments(self, instruments: tuple[Instrument, ...]) -> None:
            self.calls += 1

        async def persist_tick(self, tick: Tick) -> bool:
            del tick
            return True

    persistence = RecordingPersistence()
    service = MarketDataService(ContractFixtureAdapter(), persistence=persistence)
    await service.start()
    assert persistence.calls == 1
    await service.list_instruments(refresh=True)
    assert persistence.calls == 2
    await service.close()


@pytest.mark.asyncio
async def test_reconnect_backoff_increases_after_tick_then_stream_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import app.services.market_data as market_data_module

    class RepeatedFailureAdapter(ContractFixtureAdapter):
        async def close(self) -> None:
            return None

        def subscribe_ticks(self, symbol: str) -> AsyncIterator[Tick]:
            async def stream() -> AsyncIterator[Tick]:
                yield Tick(
                    provider="fixture",
                    symbol=symbol,
                    quote=Decimal("1.25"),
                    provider_timestamp=datetime(2026, 1, 1, tzinfo=UTC),
                    received_at=datetime.now(UTC),
                )
                raise BrokerAdapterError(
                    BrokerError(
                        provider="fixture",
                        code="STREAM_DROPPED",
                        message="fixture stream ended",
                        retryable=True,
                    )
                )
            return stream()

    delays: list[float] = []
    service: MarketDataService

    async def capture_sleep(delay: float) -> None:
        delays.append(delay)
        if len(delays) == 2:
            service._stopping = True

    monkeypatch.setattr(market_data_module.random, "uniform", lambda low, high: 1.0)
    monkeypatch.setattr(market_data_module.asyncio, "sleep", capture_sleep)
    service = MarketDataService(
        RepeatedFailureAdapter(),
        reconnect_initial_seconds=1,
        reconnect_max_seconds=8,
        reconnect_stable_seconds=60,
    )
    await service.start()
    service.watch("TEST_SYMBOL")
    await asyncio.wait_for(service._tasks["TEST_SYMBOL"], timeout=1)
    assert delays == [1, 2]
    await service.close()



@pytest.mark.asyncio
async def test_market_service_does_not_count_deduplicated_tick_as_inserted() -> None:
    class DeduplicatingPersistence:
        async def upsert_instruments(self, instruments: tuple[Instrument, ...]) -> None:
            del instruments

        async def persist_tick(self, tick: Tick) -> bool:
            del tick
            return False

    class SingleTickAdapter(ContractFixtureAdapter):
        def subscribe_ticks(self, symbol: str) -> AsyncIterator[Tick]:
            async def stream() -> AsyncIterator[Tick]:
                yield Tick(
                    provider="fixture",
                    symbol=symbol,
                    quote=Decimal("1.25"),
                    provider_timestamp=datetime(2026, 1, 1, tzinfo=UTC),
                    received_at=datetime.now(UTC),
                )
                await asyncio.Event().wait()

            return stream()

    service = MarketDataService(
        SingleTickAdapter(),
        persistence=DeduplicatingPersistence(),
    )
    await service.start()
    service.watch("TEST_SYMBOL")
    for _ in range(100):
        if service.accepted_tick_count:
            break
        await asyncio.sleep(0.01)

    assert service.accepted_tick_count == 1
    assert service.inserted_tick_count == 0
    await service.close()

@pytest.mark.asyncio
async def test_catalogue_cache_refreshes_after_ttl_and_coalesces_concurrent_reads() -> None:
    class CountingDiscoveryAdapter(ContractFixtureAdapter):
        def __init__(self) -> None:
            self.discovery_calls = 0

        async def list_active_instruments(self) -> Sequence[Instrument]:
            self.discovery_calls += 1
            return await super().list_active_instruments()

    adapter = CountingDiscoveryAdapter()
    service = MarketDataService(adapter, catalogue_refresh_seconds=0.01)
    await service.start()
    assert adapter.discovery_calls == 1

    await service.list_instruments()
    assert adapter.discovery_calls == 1

    await asyncio.sleep(0.02)
    await asyncio.gather(
        service.list_instruments(),
        service.list_instruments(),
        service.list_instruments(),
    )
    assert adapter.discovery_calls == 2
    await service.close()


def test_service_rejects_invalid_catalogue_refresh_duration() -> None:
    with pytest.raises(ValueError, match="Catalogue refresh"):
        MarketDataService(
            ContractFixtureAdapter(),
            catalogue_refresh_seconds=0,
        )

@pytest.mark.asyncio
async def test_watch_reconnects_when_live_stream_becomes_silent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import app.services.market_data as market_data_module

    class SilentAdapter(ContractFixtureAdapter):
        def __init__(self) -> None:
            self.close_calls = 0
            self.subscription_calls = 0

        async def close(self) -> None:
            self.close_calls += 1

        def subscribe_ticks(self, symbol: str) -> AsyncIterator[Tick]:
            async def stream() -> AsyncIterator[Tick]:
                self.subscription_calls += 1
                yield Tick(
                    provider="fixture",
                    symbol=symbol,
                    quote=Decimal("1.25"),
                    provider_timestamp=datetime.now(UTC),
                    received_at=datetime.now(UTC),
                )
                await asyncio.Event().wait()

            return stream()

    adapter = SilentAdapter()
    service = MarketDataService(
        adapter,
        stale_after_seconds=0.01,
        reconnect_initial_seconds=0.01,
        reconnect_max_seconds=0.02,
    )

    async def stop_after_retry(_delay: float) -> None:
        service._stopping = True

    monkeypatch.setattr(market_data_module.asyncio, "sleep", stop_after_retry)
    await service.start()
    service.watch("TEST_SYMBOL")
    await asyncio.wait_for(service._tasks["TEST_SYMBOL"], timeout=1)

    assert adapter.subscription_calls == 1
    assert adapter.close_calls == 1
    assert service.monitor.reconnect_count == 1
    assert service.monitor.last_valid_tick_at is not None
    await service.close()


@pytest.mark.asyncio
async def test_watch_task_status_reports_running_stopped_and_missing_symbols() -> None:
    service = MarketDataService(ContractFixtureAdapter())
    running = asyncio.create_task(asyncio.Event().wait())
    stopped = asyncio.create_task(asyncio.sleep(0))
    service._tasks["RUNNING"] = running
    service._tasks["STOPPED"] = stopped
    await asyncio.sleep(0)

    assert service.watch_task_status(("RUNNING", "STOPPED", "MISSING")) == {
        "RUNNING": True,
        "STOPPED": False,
        "MISSING": False,
    }
    await service.close()


@pytest.mark.asyncio
async def test_market_service_persists_out_of_order_tick_quality_event() -> None:
    class RecordingPersistence:
        def __init__(self) -> None:
            self.events: list[tuple[str, str, dict[str, str]]] = []
            self.event_received = asyncio.Event()

        async def upsert_instruments(self, instruments: tuple[Instrument, ...]) -> None:
            del instruments

        async def persist_tick(self, tick: Tick) -> bool:
            del tick
            return True

        async def persist_quality_event(
            self,
            tick: Tick,
            event_type: str,
            severity: str,
            details: dict[str, str],
        ) -> None:
            del tick
            self.events.append((event_type, severity, details))
            self.event_received.set()

    class OutOfOrderAdapter(ContractFixtureAdapter):
        def subscribe_ticks(self, symbol: str) -> AsyncIterator[Tick]:
            async def stream() -> AsyncIterator[Tick]:
                now = datetime.now(UTC)
                yield Tick(
                    provider="fixture",
                    symbol=symbol,
                    quote=Decimal("1.25"),
                    provider_timestamp=now,
                    received_at=now,
                )
                yield Tick(
                    provider="fixture",
                    symbol=symbol,
                    quote=Decimal("1.24"),
                    provider_timestamp=now - timedelta(seconds=1),
                    received_at=datetime.now(UTC),
                )
                yield Tick(
                    provider="fixture",
                    symbol=symbol,
                    quote=Decimal("1.23"),
                    provider_timestamp=now - timedelta(seconds=2),
                    received_at=datetime.now(UTC),
                )
                await asyncio.Event().wait()

            return stream()

    persistence = RecordingPersistence()
    service = MarketDataService(OutOfOrderAdapter(), persistence=persistence)
    await service.start()
    service.watch("TEST_SYMBOL")
    await asyncio.wait_for(persistence.event_received.wait(), timeout=1)

    assert len(persistence.events) == 1
    event_type, severity, details = persistence.events[0]
    assert event_type == "out_of_order_tick"
    assert severity == "warning"
    assert details["symbol"] == "TEST_SYMBOL"
    assert service.accepted_tick_count == 1
    await service.close()
