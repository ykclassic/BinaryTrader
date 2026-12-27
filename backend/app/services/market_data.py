"""Application-level market-data orchestration and bounded reconnect loops."""
import asyncio
import logging
import random
import time
from collections.abc import AsyncIterator, Sequence
from typing import Protocol

from app.brokers.base.protocols import MarketDataAdapter
from app.domain.errors import BrokerAdapterError
from app.domain.models import FeedStatus, Instrument, Tick
from app.services.feed_monitor import FeedMonitor
from app.services.postgres_market_data import PersistenceError

logger = logging.getLogger(__name__)


class MarketDataPersistence(Protocol):
    """Minimal durable-storage contract used by the market-data service."""

    async def upsert_instruments(self, instruments: tuple[Instrument, ...]) -> None:
        ...

    async def persist_tick(self, tick: Tick) -> bool:
        ...

    async def persist_quality_event(
        self,
        tick: Tick,
        event_type: str,
        severity: str,
        details: dict[str, str],
    ) -> None:
        ...


class MarketDataService:
    """Own one read-only adapter and expose normalized discovery/feed operations."""

    def __init__(
        self,
        adapter: MarketDataAdapter,
        stale_after_seconds: float = 3.0,
        reconnect_initial_seconds: float = 1.0,
        reconnect_max_seconds: float = 30.0,
        reconnect_stable_seconds: float = 60.0,
        persistence: MarketDataPersistence | None = None,
        catalogue_refresh_seconds: float = 300.0,
    ) -> None:
        if reconnect_initial_seconds <= 0 or reconnect_max_seconds < reconnect_initial_seconds:
            raise ValueError("Reconnect backoff bounds are invalid.")
        if reconnect_stable_seconds <= 0:
            raise ValueError("Reconnect stable duration must be positive.")
        if catalogue_refresh_seconds <= 0:
            raise ValueError("Catalogue refresh duration must be positive.")
        self.adapter = adapter
        self.monitor = FeedMonitor(adapter.metadata.provider, stale_after_seconds)
        self.reconnect_initial = reconnect_initial_seconds
        self.reconnect_max = reconnect_max_seconds
        self.reconnect_stable_seconds = reconnect_stable_seconds
        self.persistence = persistence
        self.catalogue_refresh_seconds = catalogue_refresh_seconds
        self._instruments: tuple[Instrument, ...] = ()
        self._catalogue_refreshed_at: float | None = None
        self._catalogue_lock = asyncio.Lock()
        self._tasks: dict[str, asyncio.Task[None]] = {}
        self._stopping = False
        self.accepted_tick_count = 0
        self.inserted_tick_count = 0
        self._active_quality_events: set[tuple[str, str]] = set()

    async def start(self) -> None:
        """Connect and discover instruments; does not subscribe unless configured."""
        self.monitor.mark_connecting()
        try:
            await self.adapter.connect()
            self.monitor.mark_connected()
            self._instruments = tuple(await self.adapter.list_active_instruments())
            if self.persistence is not None:
                await self.persistence.upsert_instruments(self._instruments)
            self._catalogue_refreshed_at = time.monotonic()
        except Exception:
            self.monitor.mark_degraded()
            raise

    async def close(self) -> None:
        self._stopping = True
        tasks = tuple(self._tasks.values())
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._tasks.clear()
        await self.adapter.close()

    async def list_instruments(self, refresh: bool = False) -> Sequence[Instrument]:
        """Return cached instruments and refresh the provider catalogue at a bounded TTL.

        Explicit refresh requests remain supported, but concurrent callers share
        the refresh already in progress. Ordinary dashboard polling therefore
        reads the cache and cannot trigger a provider-wide request every few seconds.
        """
        requested_refresh_at = self._catalogue_refreshed_at
        refresh_due = (
            not self._instruments
            or self._catalogue_refreshed_at is None
            or time.monotonic() - self._catalogue_refreshed_at
            >= self.catalogue_refresh_seconds
        )
        if refresh or refresh_due:
            async with self._catalogue_lock:
                refresh_due = (
                    not self._instruments
                    or self._catalogue_refreshed_at is None
                    or time.monotonic() - self._catalogue_refreshed_at
                    >= self.catalogue_refresh_seconds
                )
                force_refresh = (
                    refresh
                    and self._catalogue_refreshed_at == requested_refresh_at
                )
                if force_refresh or refresh_due:
                    await self.adapter.connect()
                    instruments = tuple(await self.adapter.list_active_instruments())
                    if self.persistence is not None:
                        try:
                            await self.persistence.upsert_instruments(instruments)
                        except PersistenceError:
                            self.monitor.mark_degraded()
                            raise
                    self._instruments = instruments
                    self._catalogue_refreshed_at = time.monotonic()
        return self._instruments

    async def get_feed_status(self) -> FeedStatus:
        adapter_status = await self.adapter.get_feed_status()
        monitor_status = self.monitor.snapshot()
        state = (
            monitor_status.state
            if monitor_status.state.value
            in {"connecting", "subscribed", "reconnecting", "degraded"}
            else adapter_status.state
        )
        return monitor_status.model_copy(
            update={
                "state": state,
                "connected_at": adapter_status.connected_at or monitor_status.connected_at,
                "last_message_at": adapter_status.last_message_at or monitor_status.last_message_at,
                "reconnect_count": max(
                    adapter_status.reconnect_count, monitor_status.reconnect_count
                ),
                "active_subscriptions": adapter_status.active_subscriptions,
            }
        )

    def watch(self, symbol: str) -> asyncio.Task[None]:
        if not self._instruments:
            raise RuntimeError("Discover active instruments before starting a feed watch.")
        if not any(item.symbol == symbol and item.is_active for item in self._instruments):
            raise ValueError("Only provider-discovered active instruments can be watched.")
        if symbol in self._tasks and not self._tasks[symbol].done():
            return self._tasks[symbol]
        self._stopping = False
        task = asyncio.create_task(self._watch_loop(symbol), name=f"market-feed-{symbol}")
        self._tasks[symbol] = task
        return task

    def watch_task_status(self, symbols: Sequence[str]) -> dict[str, bool]:
        """Return whether each configured symbol has a live ingestion task."""
        statuses: dict[str, bool] = {}
        for symbol in symbols:
            task = self._tasks.get(symbol)
            statuses[symbol] = task is not None and not task.done()
        return statuses

    async def _iter_ticks_with_timeout(self, symbol: str) -> AsyncIterator[Tick]:
        """Reconnect a silent stream instead of waiting indefinitely for another tick."""
        iterator = self.adapter.subscribe_ticks(symbol).__aiter__()
        timeout_seconds = self.monitor.stale_after.total_seconds()
        try:
            while True:
                try:
                    tick = await asyncio.wait_for(
                        anext(iterator),
                        timeout=timeout_seconds,
                    )
                except StopAsyncIteration:
                    return
                except TimeoutError as exc:
                    logger.warning(
                        "market_feed_tick_timeout",
                        extra={
                            "symbol": symbol,
                            "stale_after_seconds": timeout_seconds,
                        },
                    )
                    raise TimeoutError(
                        f"No tick received for {symbol} within {timeout_seconds} seconds."
                    ) from exc
                yield tick
        finally:
            close = getattr(iterator, "aclose", None)
            if close is not None:
                await close()

    async def _watch_loop(self, symbol: str) -> None:
        delay = self.reconnect_initial
        while not self._stopping:
            connected_at = 0.0
            try:
                await self.adapter.connect()
                connected_at = time.monotonic()
                self.monitor.mark_subscribed(len(self._tasks))
                async for tick in self._iter_ticks_with_timeout(symbol):
                    accepted, quality_issue = self.monitor.evaluate_tick(tick)
                    if not accepted:
                        if quality_issue is not None and self.persistence is not None:
                            issue_key = (symbol, quality_issue.event_type)
                            # Persist once per continuous anomaly episode. Repeated
                            # bad ticks must not create an unbounded event flood.
                            if issue_key not in self._active_quality_events:
                                try:
                                    await self.persistence.persist_quality_event(
                                        tick,
                                        quality_issue.event_type,
                                        quality_issue.severity,
                                        quality_issue.details,
                                    )
                                except PersistenceError:
                                    self.monitor.mark_degraded()
                                    logger.error(
                                        "market_quality_event_persistence_stopped",
                                        extra={
                                            "symbol": symbol,
                                            "event_type": quality_issue.event_type,
                                        },
                                        exc_info=False,
                                    )
                                    return
                                self._active_quality_events.add(issue_key)
                        continue

                    self._active_quality_events.discard((symbol, "out_of_order_tick"))
                    self.accepted_tick_count += 1
                    if self.persistence is not None:
                        try:
                            inserted = await self.persistence.persist_tick(tick)
                            if inserted:
                                self.inserted_tick_count += 1
                        except PersistenceError:
                            self.monitor.mark_degraded()
                            logger.error(
                                "market_tick_persistence_stopped",
                                extra={"symbol": symbol},
                                exc_info=False,
                            )
                            return
                if self._stopping:
                    return
                raise RuntimeError("Tick stream ended unexpectedly.")
            except asyncio.CancelledError:
                raise
            except BrokerAdapterError as exc:
                if self._stopping:
                    return
                if not exc.error.retryable:
                    self.monitor.mark_degraded()
                    logger.error(
                        "market_feed_stopped_non_retryable",
                        extra={"symbol": symbol, "provider_code": exc.error.code},
                    )
                    return
                self.monitor.mark_reconnecting()
                connection_duration = time.monotonic() - connected_at if connected_at else 0.0
                if connection_duration >= self.reconnect_stable_seconds:
                    delay = self.reconnect_initial
                retry_delay = min(self.reconnect_max, delay * random.uniform(0.8, 1.2))
                logger.warning(
                    "market_feed_reconnecting",
                    extra={
                        "symbol": symbol,
                        "provider_code": exc.error.code,
                        "retry_delay_seconds": round(retry_delay, 2),
                        "connection_duration_seconds": round(time.monotonic() - connected_at, 2)
                        if connected_at else None,
                    },
                )
                await self.adapter.close()
                await asyncio.sleep(retry_delay)
                delay = min(delay * 2, self.reconnect_max)
            except Exception as exc:
                if self._stopping:
                    return
                self.monitor.mark_reconnecting()
                connection_duration = time.monotonic() - connected_at if connected_at else 0.0
                if connection_duration >= self.reconnect_stable_seconds:
                    delay = self.reconnect_initial
                retry_delay = min(self.reconnect_max, delay * random.uniform(0.8, 1.2))
                logger.warning(
                    "market_feed_reconnecting",
                    extra={
                        "symbol": symbol,
                        "error_type": type(exc).__name__,
                        "retry_delay_seconds": round(retry_delay, 2),
                        "connection_duration_seconds": round(time.monotonic() - connected_at, 2)
                        if connected_at else None,
                    },
                )
                await self.adapter.close()
                await asyncio.sleep(retry_delay)
                delay = min(delay * 2, self.reconnect_max)
