"""Read-only Deriv public WebSocket market-data adapter."""
import asyncio
import json
import logging
from collections import defaultdict
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any, cast

import anyio
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed, WebSocketException

from app.brokers.deriv.normalizers import (
    normalize_contract_capability,
    normalize_error,
    normalize_history,
    normalize_instrument,
    normalize_tick,
)
from app.domain.errors import BrokerAdapterError
from app.domain.models import (
    BrokerEnvironment,
    BrokerError,
    BrokerMetadata,
    ContractCapability,
    FeedState,
    FeedStatus,
    Instrument,
    Tick,
)

logger = logging.getLogger(__name__)
DEFAULT_PUBLIC_WS_URL = "wss://api.derivws.com/trading/v1/options/ws/public"


class DerivMarketDataAdapter:
    """Deriv public API adapter; deliberately contains no authenticated operations."""

    def __init__(
        self,
        websocket_url: str = DEFAULT_PUBLIC_WS_URL,
        request_timeout_seconds: float = 12.0,
        cleanup_timeout_seconds: float = 5.0,
        heartbeat_interval_seconds: float = 30.0,
    ) -> None:
        if heartbeat_interval_seconds < 10 or heartbeat_interval_seconds > 60:
            raise ValueError("heartbeat_interval_seconds must be between 10 and 60.")
        self._websocket_url = websocket_url
        self._request_timeout = request_timeout_seconds
        self._cleanup_timeout = cleanup_timeout_seconds
        self._heartbeat_interval = heartbeat_interval_seconds
        self._socket: ClientConnection | None = None
        self._reader_task: asyncio.Task[None] | None = None
        self._heartbeat_task: asyncio.Task[None] | None = None
        self._pending: dict[int, asyncio.Future[dict[str, Any]]] = {}
        self._queues: dict[str, set[asyncio.Queue[Tick | Exception | None]]] = defaultdict(set)
        # One upstream Deriv subscription is shared by every local consumer of a symbol.
        # Per-symbol locks serialize first-subscribe/last-unsubscribe transitions.
        self._subscription_locks: dict[str, asyncio.Lock] = {}
        self._provider_subscribed: set[str] = set()
        self._subscription_ids: dict[str, str] = {}
        self._next_request_id = 0
        self._connected_at: datetime | None = None
        self._last_message_at: datetime | None = None
        self._last_valid_tick_at: datetime | None = None
        self._reconnect_count = 0
        self._closed = False
        self._connect_lock = asyncio.Lock()

    @property
    def metadata(self) -> BrokerMetadata:
        return BrokerMetadata(
            provider="deriv",
            api_version="public-options-websocket",
            supported_environments=(BrokerEnvironment.PRODUCTION,),
        )

    async def connect(self) -> None:
        """Open the unauthenticated public market-data endpoint."""
        async with self._connect_lock:
            if (
                self._socket is not None
                and self._reader_task is not None
                and not self._reader_task.done()
            ):
                return
            self._closed = False
            try:
                self._socket = await connect(
                    self._websocket_url,
                    open_timeout=self._request_timeout,
                    close_timeout=5,
                    ping_interval=20,
                    ping_timeout=20,
                    max_size=2**20,
                )
            except (OSError, TimeoutError, WebSocketException) as exc:
                raise self._connection_error(exc) from exc
            self._connected_at = datetime.now(UTC)
            self._reader_task = asyncio.create_task(
                self._reader_loop(), name="deriv-ws-reader"
            )
            self._heartbeat_task = asyncio.create_task(
                self._heartbeat_loop(), name="deriv-ws-heartbeat"
            )

    async def close(self) -> None:
        """Close the public socket and wake pending requests/subscribers."""
        self._closed = True
        heartbeat_task = self._heartbeat_task
        self._heartbeat_task = None
        if heartbeat_task is not None and heartbeat_task is not asyncio.current_task():
            heartbeat_task.cancel()
            try:
                await heartbeat_task
            except asyncio.CancelledError:
                pass
        task = self._reader_task
        self._reader_task = None
        if task is not None and task is not asyncio.current_task():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        socket = self._socket
        self._socket = None
        if socket is not None:
            await socket.close()
        self._fail_pending(
            self._normalized_adapter_error(
                "CONNECTION_CLOSED", "The market-data connection closed.", False
            )
        )
        self._finish_queues()
        self._provider_subscribed.clear()
        self._subscription_ids.clear()

    async def get_feed_status(self) -> FeedStatus:
        connected = (
            self._socket is not None
            and self._reader_task is not None
            and not self._reader_task.done()
        )
        return FeedStatus(
            provider="deriv",
            state=(
                FeedState.SUBSCRIBED
                if connected and any(self._queues.values())
                else FeedState.CONNECTED if connected else FeedState.STOPPED
            ),
            connected_at=self._connected_at,
            last_message_at=self._last_message_at,
            last_valid_tick_at=self._last_valid_tick_at,
            reconnect_count=self._reconnect_count,
            active_subscriptions=sum(len(queues) for queues in self._queues.values()),
            stale=self._last_valid_tick_at is None,
        )

    async def list_active_instruments(self) -> tuple[Instrument, ...]:
        response = await self._request({"active_symbols": "full"})
        records = response.get("active_symbols")
        if not isinstance(records, list):
            raise self._protocol_error("Active-symbol response was malformed: expected a list.")
        if not records:
            raise self._protocol_error(
                "Active-symbol response was empty; Deriv returned no instruments."
            )
        instruments: list[Instrument] = []
        for index, row in enumerate(records):
            if not isinstance(row, dict):
                raise self._protocol_error(
                    f"Active-symbol record at index {index} was malformed: expected an object."
                )
            try:
                instruments.append(normalize_instrument(cast(dict[str, Any], row)))
            except (TypeError, ValueError) as exc:
                raise self._protocol_error(
                    f"Active-symbol record at index {index} was malformed: {exc}"
                ) from exc
        return tuple(instruments)

    async def get_contract_capabilities(
        self, symbol: str
    ) -> tuple[ContractCapability, ...]:
        response = await self._request({"contracts_for": symbol})
        records = response.get("contracts_for")
        if not isinstance(records, dict):
            raise self._protocol_error("Contract-capability response was malformed.")
        available = records.get("available")
        if not isinstance(available, list):
            raise self._protocol_error("Contract-capability list was missing.")
        return tuple(
            normalize_contract_capability(cast(dict[str, Any], row), symbol)
            for row in available
        )

    async def get_historical_ticks(
        self, symbol: str, *, start: datetime | None = None, count: int = 100
    ) -> tuple[Tick, ...]:
        if count < 1 or count > 5000:
            raise ValueError("count must be between 1 and 5000.")
        request: dict[str, Any] = {
            "ticks_history": symbol,
            "count": count,
            "end": "latest",
            "style": "ticks",
        }
        if start is not None:
            if start.tzinfo is None or start.utcoffset() is None:
                raise ValueError("start must be timezone-aware.")
            request["start"] = int(start.timestamp())
        response = await self._request(request)
        history = response.get("history")
        if not isinstance(history, dict):
            raise self._protocol_error("Historical-tick response was malformed.")
        try:
            return normalize_history(history, symbol)
        except ValueError as exc:
            raise self._protocol_error(str(exc)) from exc

    async def subscribe_ticks(self, symbol: str) -> AsyncIterator[Tick]:
        """Share one provider subscription among all local consumers of a symbol."""
        queue: asyncio.Queue[Tick | Exception | None] = asyncio.Queue(maxsize=1000)
        lock = self._subscription_locks.setdefault(symbol, asyncio.Lock())

        # Register the local consumer before requesting the provider stream so the
        # first tick cannot arrive before this consumer has a queue.
        async with lock:
            self._queues[symbol].add(queue)
            try:
                if symbol not in self._provider_subscribed:
                    subscribe_task = asyncio.create_task(
                        self._request({"ticks": symbol, "subscribe": 1})
                    )
                    try:
                        response = await asyncio.shield(subscribe_task)
                    except asyncio.CancelledError:
                        await self._reconcile_cancelled_subscribe(symbol, subscribe_task)
                        raise
                    subscription = response.get("subscription")
                    if isinstance(subscription, dict) and subscription.get("id") is not None:
                        self._subscription_ids[symbol] = str(subscription["id"])
                    self._provider_subscribed.add(symbol)
            except BaseException:
                self._queues[symbol].discard(queue)
                if not self._queues[symbol]:
                    self._queues.pop(symbol, None)
                raise

        try:
            while True:
                item = await queue.get()
                if item is None:
                    return
                if isinstance(item, Exception):
                    raise item
                yield item
        finally:
            # Shield local cleanup from request cancellation. Waiting for a
            # concurrent subscribe is bounded by the provider request timeout;
            # only the provider unsubscribe uses the shorter cleanup timeout.
            with anyio.CancelScope(shield=True):
                async with lock:
                    self._queues[symbol].discard(queue)
                    if not self._queues[symbol]:
                        self._queues.pop(symbol, None)
                        self._provider_subscribed.discard(symbol)
                        subscription_id = self._subscription_ids.pop(symbol, None)
                        if (
                            subscription_id is not None
                            and self._socket is not None
                            and self._reader_task is not None
                            and not self._reader_task.done()
                        ):
                            try:
                                with anyio.fail_after(self._cleanup_timeout):
                                    await self._request({"forget": subscription_id})
                            except BrokerAdapterError as exc:
                                code = exc.error.code
                                if code == "REQUEST_TIMEOUT":
                                    failure_kind = "timeout"
                                elif code in {"CONNECTION_ERROR", "CONNECTION_CLOSED"}:
                                    failure_kind = "socket_or_transport_failure"
                                else:
                                    failure_kind = "provider_rejection"
                                logger.warning(
                                    "deriv_subscription_cleanup_failed",
                                    extra={
                                        "symbol": symbol,
                                        "subscription_id": subscription_id,
                                        "failure_kind": failure_kind,
                                        "error_type": type(exc).__name__,
                                        "provider_code": code,
                                        "retryable": exc.error.retryable,
                                        "error_message": exc.error.message[:200],
                                    },
                                )
                            except TimeoutError as exc:
                                logger.warning(
                                    "deriv_subscription_cleanup_failed",
                                    extra={
                                        "symbol": symbol,
                                        "subscription_id": subscription_id,
                                        "failure_kind": "timeout",
                                        "error_type": type(exc).__name__,
                                        "provider_code": None,
                                        "error_message": (
                                            "Unsubscribe cleanup exceeded its timeout."
                                        ),
                                    },
                                )
                            except Exception as exc:
                                logger.warning(
                                    "deriv_subscription_cleanup_failed",
                                    extra={
                                        "symbol": symbol,
                                        "subscription_id": subscription_id,
                                        "failure_kind": "unexpected_error",
                                        "error_type": type(exc).__name__,
                                        "provider_code": None,
                                        "error_message": str(exc)[:200],
                                    },
                                )
                            else:
                                logger.debug(
                                    "deriv_subscription_cleanup_succeeded",
                                    extra={
                                        "symbol": symbol,
                                        "subscription_id": subscription_id,
                                    },
                                )

    async def _reconcile_cancelled_subscribe(
        self,
        symbol: str,
        request_task: asyncio.Task[dict[str, Any]],
    ) -> None:
        """Resolve an in-flight provider subscription before dropping its consumer."""
        with anyio.CancelScope(shield=True):
            try:
                response = await asyncio.wait_for(
                    asyncio.shield(request_task),
                    timeout=self._request_timeout + self._cleanup_timeout,
                )
            except BrokerAdapterError as exc:
                if exc.error.code in {
                    "REQUEST_TIMEOUT",
                    "CONNECTION_ERROR",
                    "CONNECTION_CLOSED",
                }:
                    await self._close_after_uncertain_subscribe(symbol, type(exc).__name__)
                return
            except Exception as exc:
                await self._close_after_uncertain_subscribe(symbol, type(exc).__name__)
                return

            subscription = response.get("subscription")
            subscription_id = (
                str(subscription["id"])
                if isinstance(subscription, dict) and subscription.get("id") is not None
                else None
            )
            if subscription_id is None:
                await self._close_after_uncertain_subscribe(symbol, "missing_subscription_id")
                return

            try:
                with anyio.fail_after(self._cleanup_timeout):
                    await self._request({"forget": subscription_id})
            except Exception as exc:
                await self._close_after_uncertain_subscribe(symbol, type(exc).__name__)

    async def _close_after_uncertain_subscribe(self, symbol: str, reason: str) -> None:
        """Close the socket when a cancelled subscribe cannot be reconciled safely."""
        logger.warning(
            "deriv_cancelled_subscribe_connection_reset",
            extra={"symbol": symbol, "reason": reason},
        )
        try:
            await self.close()
        except Exception as exc:
            logger.warning(
                "deriv_cancelled_subscribe_connection_reset_failed",
                extra={"symbol": symbol, "error_type": type(exc).__name__},
            )

    async def _heartbeat_loop(self) -> None:
        """Keep the Deriv API session active with its application-level ping."""
        try:
            while not self._closed:
                await asyncio.sleep(self._heartbeat_interval)
                socket = self._socket
                reader = self._reader_task
                if socket is None or reader is None or reader.done():
                    return
                try:
                    await self._request({"ping": 1})
                    logger.debug("deriv_application_ping_succeeded")
                except BrokerAdapterError as exc:
                    logger.warning(
                        "deriv_application_ping_failed",
                        extra={"provider_code": exc.error.code},
                    )
                    self._fail_pending(exc)
                    self._fail_queues(exc)
                    current_socket = self._socket
                    if current_socket is not None:
                        await current_socket.close()
                    return
        except asyncio.CancelledError:
            raise

    async def _request(self, payload: dict[str, Any]) -> dict[str, Any]:
        await self.connect()
        socket = self._socket
        if socket is None:
            raise self._connection_error(RuntimeError("socket unavailable"))
        self._next_request_id += 1
        request_id = self._next_request_id
        future: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        self._pending[request_id] = future
        try:
            await socket.send(json.dumps({**payload, "req_id": request_id}))
            return await asyncio.wait_for(future, timeout=self._request_timeout)
        except TimeoutError as exc:
            raise self._normalized_adapter_error(
                "REQUEST_TIMEOUT", "The market-data provider did not respond in time.", True
            ) from exc
        except (OSError, ConnectionClosed, WebSocketException) as exc:
            raise self._connection_error(exc) from exc
        finally:
            self._pending.pop(request_id, None)

    async def _reader_loop(self) -> None:
        socket = self._socket
        if socket is None:
            return
        try:
            async for raw_message in socket:
                self._last_message_at = datetime.now(UTC)
                try:
                    message = json.loads(raw_message)
                except (json.JSONDecodeError, TypeError):
                    logger.warning("deriv_invalid_json_message")
                    continue
                if isinstance(message, dict):
                    self._dispatch_message(cast(dict[str, Any], message))
            if not self._closed:
                close_code = getattr(socket, "close_code", None)
                close_reason = getattr(socket, "close_reason", None)
                logger.warning(
                    "deriv_websocket_closed",
                    extra={
                        "close_code": close_code,
                        "close_reason": str(close_reason or "")[:160],
                        "closure_mode": "normal_iterator_end",
                    },
                )
                error = self._connection_error(RuntimeError("provider closed the WebSocket"))
                self._fail_pending(error)
                self._fail_queues(error)
        except asyncio.CancelledError:
            raise
        except (ConnectionClosed, OSError, WebSocketException) as exc:
            if isinstance(exc, ConnectionClosed):
                received_close = getattr(exc, "rcvd", None)
                sent_close = getattr(exc, "sent", None)
                close_code = (
                    getattr(received_close, "code", None)
                    if received_close is not None
                    else getattr(exc, "code", None)
                )
                close_reason = (
                    getattr(received_close, "reason", "")
                    if received_close is not None
                    else getattr(exc, "reason", "")
                )
                logger.warning(
                    "deriv_websocket_closed",
                    extra={
                        "close_code": close_code,
                        "close_reason": str(close_reason or "")[:160],
                        "sent_close_code": getattr(sent_close, "code", None),
                        "sent_close_reason": str(getattr(sent_close, "reason", "") or "")[:160],
                        "closure_mode": "exception",
                    },
                )
            else:
                logger.warning(
                    "deriv_websocket_transport_failed",
                    extra={
                        "error_type": type(exc).__name__,
                        "transport_error": str(exc)[:200],
                    },
                )
            error = self._connection_error(exc)
            self._fail_pending(error)
            self._fail_queues(error)
        except Exception as exc:
            logger.error(
                "deriv_reader_failed",
                extra={"error_type": type(exc).__name__},
            )
            error = self._normalized_adapter_error(
                "READER_FAILURE", "The provider message reader stopped unexpectedly.", True
            )
            self._fail_pending(error)
            self._fail_queues(error)
        finally:
            if not self._closed:
                self._socket = None
                heartbeat_task = self._heartbeat_task
                self._heartbeat_task = None
                if (
                    heartbeat_task is not None
                    and heartbeat_task is not asyncio.current_task()
                    and not heartbeat_task.done()
                ):
                    heartbeat_task.cancel()

    def _dispatch_message(self, message: dict[str, Any]) -> None:
        request_id = message.get("req_id")
        if isinstance(request_id, int):
            future = self._pending.get(request_id)
            if future is not None and not future.done():
                if "error" in message:
                    future.set_exception(normalize_error(message))
                else:
                    future.set_result(message)
        tick_data = message.get("tick")
        if isinstance(tick_data, dict):
            try:
                tick = normalize_tick(tick_data)
            except (ValueError, TypeError):
                logger.warning("deriv_invalid_tick_payload")
                return
            self._last_valid_tick_at = tick.received_at
            for queue in tuple(self._queues.get(tick.symbol, ())):
                if queue.full():
                    while not queue.empty():
                        try:
                            queue.get_nowait()
                        except asyncio.QueueEmpty:
                            break
                    queue.put_nowait(
                        self._normalized_adapter_error(
                            "SUBSCRIBER_OVERFLOW",
                            (
                                "Tick consumer fell behind; the stream was stopped "
                                "to avoid silent data loss."
                            ),
                            True,
                        )
                    )
                    continue
                queue.put_nowait(tick)

    def _fail_pending(self, error: BrokerAdapterError) -> None:
        for future in tuple(self._pending.values()):
            if not future.done():
                future.set_exception(error)

    def _fail_queues(self, error: Exception) -> None:
        for queues in tuple(self._queues.values()):
            for queue in tuple(queues):
                if queue.full():
                    try:
                        queue.get_nowait()
                    except asyncio.QueueEmpty:
                        pass
                queue.put_nowait(error)

    def _finish_queues(self) -> None:
        for queues in tuple(self._queues.values()):
            for queue in tuple(queues):
                if queue.full():
                    try:
                        queue.get_nowait()
                    except asyncio.QueueEmpty:
                        pass
                queue.put_nowait(None)

    def _normalized_adapter_error(
        self, code: str, message: str, retryable: bool
    ) -> BrokerAdapterError:
        return BrokerAdapterError(
            BrokerError(provider="deriv", code=code, message=message, retryable=retryable)
        )

    def _connection_error(self, exc: Exception) -> BrokerAdapterError:
        self._reconnect_count += 1
        return self._normalized_adapter_error(
            "CONNECTION_ERROR",
            f"Public market-data connection failed ({type(exc).__name__}).",
            True,
        )

    def _protocol_error(self, message: str) -> BrokerAdapterError:
        return self._normalized_adapter_error("INVALID_PROVIDER_RESPONSE", message, False)
