"""Async two-step ``webot.stream.v1`` WebSocket client and RPC helpers."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import inspect
import json
import logging
import random
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

import httpx
import websockets
from websockets.exceptions import ConnectionClosed

from qwenpaw_wechat_webot.config import (
    CLIENT_NAME,
    CLIENT_VERSION,
    PROTOCOL_NAME,
    WebotConfig,
)

logger = logging.getLogger(__name__)

FATAL_HTTP_STATUSES = frozenset({401, 403, 409})
FATAL_ERROR_CODES = frozenset({"StreamConsumerOccupied", "Unauthorized", "Forbidden"})

TERMINAL_SUCCESS_STATES = frozenset({"SENT", "SUCCEEDED", "COMPLETED", "DELIVERED"})
TERMINAL_FAILURE_STATES = frozenset({"FAILED", "REJECTED", "CANCELLED"})
AMBIGUOUS_OR_PENDING_STATES = frozenset(
    {"QUEUED", "PENDING", "SENDING", "MAY_HAVE_SENT", "UNKNOWN"}
)

EventHandler = Callable[[dict[str, Any]], Awaitable[None] | None]
FatalErrorHandler = Callable[["FatalStreamError"], Awaitable[None] | None]
AckedHandler = Callable[[dict[str, Any]], Awaitable[None] | None]


class StreamError(RuntimeError):
    """Base error for ``webot.stream.v1`` transport and protocol failures."""

    def __init__(
        self,
        message: str,
        *,
        code: str | None = None,
        status: int | None = None,
        retryable: bool = False,
        detail: str | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.status = status
        self.retryable = retryable
        self.detail = detail


class FatalStreamError(StreamError):
    """Non-retryable stream error (e.g. 401/403/409 ``StreamConsumerOccupied``)."""

    def __init__(
        self,
        message: str,
        *,
        code: str | None = None,
        status: int | None = None,
        detail: str | None = None,
    ) -> None:
        super().__init__(
            message,
            code=code,
            status=status,
            retryable=False,
            detail=detail,
        )


class RetryableStreamError(StreamError):
    """Retryable stream error triggering backoff and fresh ticket exchange."""

    def __init__(
        self,
        message: str,
        *,
        code: str | None = None,
        status: int | None = None,
        retry_after_ms: int | None = None,
        detail: str | None = None,
    ) -> None:
        super().__init__(
            message,
            code=code,
            status=status,
            retryable=True,
            detail=detail,
        )
        self.retry_after_ms = retry_after_ms


class StreamRpcError(StreamError):
    """Error frame scoped to a specific ``requestId`` RPC call."""


@dataclass(frozen=True)
class TicketInfo:
    """Response from Step 1 HTTP POST ticket exchange."""

    endpoint: str
    ticket: str
    ticket_id: str
    expires_in: int
    heartbeat_seconds: int
    protocol: str


@dataclass(frozen=True)
class RpcResponse:
    """Normalized ``response`` frame from ``webot.stream.v1``."""

    request_id: str
    operation_id: str
    status: int
    headers: dict[str, Any] = field(default_factory=dict)
    body: Any = None
    body_base64: str | None = None


@dataclass(frozen=True)
class SendResult:
    """Outcome of a send operation after optional polling with same ``operationId``."""

    operation_id: str
    state: str
    response: RpcResponse | None = None
    side_effect_possible: bool = False
    attempts: int = 1


def _sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _extract_error_fields(payload: Any) -> tuple[str | None, str | None, str]:
    if isinstance(payload, dict):
        code = payload.get("code") or payload.get("error")
        detail = payload.get("detail") or payload.get("message")
        title = payload.get("title") or detail or code or "Stream error"
        return (
            str(code) if code is not None else None,
            str(detail) if detail is not None else None,
            str(title),
        )
    return (None, None, str(payload or "Stream error"))


def _connect_headers_kwarg() -> str:
    sig = inspect.signature(websockets.connect)
    if "additional_headers" in sig.parameters:
        return "additional_headers"
    return "extra_headers"


def _is_fatal_status_or_code(
    status: int | None,
    code: str | None,
    retryable: bool | None,
) -> bool:
    if retryable is False:
        return True
    if status in FATAL_HTTP_STATUSES:
        return True
    if code in FATAL_ERROR_CODES:
        return True
    return False


async def _maybe_await(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


class WebotStreamClient:
    """Async client implementing the two-step ``webot.stream.v1`` protocol."""

    def __init__(
        self,
        config: WebotConfig,
        *,
        event_handler: EventHandler | None = None,
        on_fatal_error: FatalErrorHandler | None = None,
        on_acked: AckedHandler | None = None,
    ) -> None:
        self.config = config
        self._event_handler = event_handler
        self._on_fatal_error = on_fatal_error
        self._on_acked = on_acked

        self._ws: Any = None
        self._send_lock = asyncio.Lock()
        self._running = False
        self._stopping = False
        self._connection_count = 0
        self._ticket_history: list[str] = []

        self._connection_id: str | None = None
        self._cursor: int | str | None = None
        self._head_cursor: int | str | None = None
        self._last_acked_cursor: int | str | None = None
        self._heartbeat_seconds: int = 20
        self._max_in_flight_events: int | None = None
        self._max_frame_bytes: int | None = None

        self._connected_event = asyncio.Event()
        self._stopped_event = asyncio.Event()
        self._stopped_event.set()
        self._fatal_error: FatalStreamError | None = None
        self._last_error: StreamError | None = None

        self._pending_requests: dict[str, asyncio.Future[RpcResponse]] = {}
        self._pending_acks: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._runner_task: asyncio.Task[None] | None = None
        self._heartbeat_task: asyncio.Task[None] | None = None
        self._reconnect_signal: asyncio.Event = asyncio.Event()
        self._reconnect_delay_override_ms: int | None = None

    @property
    def is_connected(self) -> bool:
        return self._connected_event.is_set() and self._ws is not None

    @property
    def connection_id(self) -> str | None:
        return self._connection_id

    @property
    def cursor(self) -> int | str | None:
        return self._cursor

    @property
    def head_cursor(self) -> int | str | None:
        return self._head_cursor

    @property
    def last_acked_cursor(self) -> int | str | None:
        return self._last_acked_cursor

    @property
    def connection_count(self) -> int:
        return self._connection_count

    @property
    def ticket_history(self) -> list[str]:
        return list(self._ticket_history)

    @property
    def fatal_error(self) -> FatalStreamError | None:
        return self._fatal_error

    @property
    def last_error(self) -> StreamError | None:
        return self._last_error

    # ------------------------------------------------------------------
    # Step 1: HTTP POST Ticket Exchange
    # ------------------------------------------------------------------

    async def exchange_ticket(self) -> TicketInfo:
        """Perform Step 1 HTTP POST to obtain a one-time stream ticket."""
        url = self.config.ticket_exchange_url()
        headers = {
            "Authorization": f"Bearer {self.config.api_key}",
            "Content-Type": "application/json",
        }
        body = {
            "consumerId": self.config.consumer_id,
            "subscriptions": list(self.config.subscriptions),
            "clientMeta": {
                "name": CLIENT_NAME,
                "version": CLIENT_VERSION,
            },
        }
        try:
            async with httpx.AsyncClient(
                timeout=self.config.connect_timeout_s
            ) as client:
                resp = await client.post(url, headers=headers, json=body)
        except httpx.HTTPError as exc:
            raise RetryableStreamError(
                f"Ticket exchange network error: {exc}",
                code="NETWORK_ERROR",
            ) from exc

        if resp.status_code != 200:
            payload: Any
            try:
                payload = resp.json()
            except ValueError:
                payload = resp.text
            code, detail, title = _extract_error_fields(payload)
            if resp.status_code in FATAL_HTTP_STATUSES or (
                400 <= resp.status_code < 500 and resp.status_code != 429
            ):
                raise FatalStreamError(
                    f"Ticket exchange rejected ({resp.status_code}): {title}",
                    code=code or f"HTTP_{resp.status_code}",
                    status=resp.status_code,
                    detail=detail,
                )
            retry_after_ms: int | None = None
            ra = resp.headers.get("Retry-After")
            if ra and ra.isdigit():
                retry_after_ms = int(ra) * 1000
            raise RetryableStreamError(
                f"Ticket exchange failed ({resp.status_code}): {title}",
                code=code or f"HTTP_{resp.status_code}",
                status=resp.status_code,
                retry_after_ms=retry_after_ms,
                detail=detail,
            )

        data = resp.json()
        protocol = data.get("protocol")
        if protocol != PROTOCOL_NAME:
            raise FatalStreamError(
                f"Unsupported stream protocol: {protocol!r} (expected {PROTOCOL_NAME!r})",
                code="UNSUPPORTED_PROTOCOL",
                status=200,
            )
        endpoint = str(data.get("endpoint") or "")
        ticket = str(data.get("ticket") or "")
        ticket_id = str(data.get("ticketId") or "")
        if not endpoint or not ticket:
            raise FatalStreamError(
                "Ticket exchange response missing endpoint or ticket",
                code="INVALID_TICKET_RESPONSE",
                status=200,
            )

        info = TicketInfo(
            endpoint=endpoint,
            ticket=ticket,
            ticket_id=ticket_id,
            expires_in=int(data.get("expiresIn", 60)),
            heartbeat_seconds=int(data.get("heartbeatSeconds", 20)),
            protocol=protocol,
        )
        self._ticket_history.append(info.ticket_id or info.ticket)
        return info

    # ------------------------------------------------------------------
    # Lifecycle & Reconnection Loop
    # ------------------------------------------------------------------

    async def start(self, *, auto_reconnect: bool = True) -> None:
        """Start connecting to ``webot.stream.v1`` and wait for initial ``hello``."""
        if self._running:
            await self.wait_connected(timeout=self.config.connect_timeout_s)
            return

        self._stopping = False
        self._fatal_error = None
        self._last_error = None
        self._stopped_event.clear()
        self._running = True

        if auto_reconnect:
            self._runner_task = asyncio.create_task(
                self._run_loop(), name="webot-stream-runner"
            )
            connected_task = asyncio.create_task(self._connected_event.wait())
            stopped_task = asyncio.create_task(self._stopped_event.wait())
            try:
                done, pending = await asyncio.wait(
                    {connected_task, stopped_task},
                    timeout=self.config.connect_timeout_s,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for p in pending:
                    p.cancel()
                if self._fatal_error is not None:
                    raise self._fatal_error
                if not self._connected_event.is_set():
                    if self._last_error is not None:
                        raise self._last_error
                    raise TimeoutError("Timed out waiting for webot.stream.v1 hello")
            finally:
                for t in (connected_task, stopped_task):
                    if not t.done():
                        t.cancel()
        else:
            try:
                ticket_info = await self.exchange_ticket()
                await self._open_socket_and_handshake(ticket_info)
            except Exception:
                self._running = False
                self._stopped_event.set()
                raise
            self._runner_task = asyncio.create_task(
                self._read_single_session(), name="webot-stream-reader"
            )

    async def stop(self) -> None:
        """Gracefully close the stream connection and stop reconnecting."""
        self._stopping = True
        self._running = False
        await self._cancel_heartbeat()
        ws = self._ws
        self._ws = None
        self._connected_event.clear()
        if ws is not None:
            try:
                await ws.close()
            except Exception:  # pragma: no cover - best-effort close
                pass
        if self._runner_task is not None:
            self._runner_task.cancel()
            try:
                await self._runner_task
            except asyncio.CancelledError:
                pass
            self._runner_task = None
        self._fail_pending(StreamError("Stream client stopped", code="STOPPED"))
        self._stopped_event.set()

    async def wait_connected(self, timeout: float | None = None) -> None:
        if self._fatal_error is not None:
            raise self._fatal_error
        if timeout is None:
            await self._connected_event.wait()
        else:
            await asyncio.wait_for(self._connected_event.wait(), timeout=timeout)
        if self._fatal_error is not None:
            raise self._fatal_error

    async def wait_until_stopped(self, timeout: float | None = None) -> None:
        if timeout is None:
            await self._stopped_event.wait()
        else:
            await asyncio.wait_for(self._stopped_event.wait(), timeout=timeout)

    async def _run_loop(self) -> None:
        attempt = 0
        try:
            while not self._stopping:
                self._reconnect_signal.clear()
                self._reconnect_delay_override_ms = None
                try:
                    ticket_info = await self.exchange_ticket()
                    await self._open_socket_and_handshake(ticket_info)
                    attempt = 0
                    await self._read_loop()
                except FatalStreamError as exc:
                    await self._handle_fatal(exc)
                    return
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    stream_err = (
                        exc
                        if isinstance(exc, StreamError)
                        else RetryableStreamError(str(exc), code="CONNECTION_ERROR")
                    )
                    self._last_error = stream_err
                    logger.warning("webot.stream.v1 connection interrupted: %s", exc)
                finally:
                    await self._teardown_socket()

                if self._stopping or self._fatal_error is not None:
                    return

                delay_s = self._compute_backoff_seconds(
                    attempt, self._reconnect_delay_override_ms
                )
                attempt += 1
                logger.info("Reconnecting webot.stream.v1 in %.2fs", delay_s)
                await asyncio.sleep(delay_s)
        finally:
            self._running = False
            await self._teardown_socket()
            self._stopped_event.set()

    async def _read_single_session(self) -> None:
        try:
            await self._read_loop()
        except FatalStreamError as exc:
            await self._handle_fatal(exc)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._last_error = (
                exc
                if isinstance(exc, StreamError)
                else RetryableStreamError(str(exc), code="CONNECTION_ERROR")
            )
        finally:
            await self._teardown_socket()
            self._running = False
            self._stopped_event.set()

    def _compute_backoff_seconds(
        self, attempt: int, override_ms: int | None
    ) -> float:
        if override_ms is not None and override_ms >= 0:
            return override_ms / 1000.0
        base = self.config.reconnect_base_delay_ms / 1000.0
        cap = self.config.reconnect_max_delay_ms / 1000.0
        exp = min(cap, base * (2 ** min(attempt, 10)))
        jitter = random.uniform(0.0, exp * 0.25)
        return min(cap, exp + jitter)

    async def _open_socket_and_handshake(self, ticket_info: TicketInfo) -> None:
        headers_kwarg = _connect_headers_kwarg()
        connect_kwargs: dict[str, Any] = {
            "subprotocols": [PROTOCOL_NAME],
            headers_kwarg: {"X-Webot-Stream-Ticket": ticket_info.ticket},
            "ping_interval": None,  # Protocol-level ping/pong frames are explicit
            "open_timeout": self.config.connect_timeout_s,
        }
        ws = await websockets.connect(ticket_info.endpoint, **connect_kwargs)
        self._ws = ws
        self._heartbeat_seconds = max(1, ticket_info.heartbeat_seconds)
        self._connection_count += 1

        # Wait for initial hello frame (handle immediate error/close gracefully)
        deadline = time.monotonic() + self.config.connect_timeout_s
        while True:
            remaining = max(0.1, deadline - time.monotonic())
            try:
                raw_message = await asyncio.wait_for(ws.recv(), timeout=remaining)
            except ConnectionClosed as exc:
                raise RetryableStreamError(
                    f"WebSocket closed before hello: {exc.code} {exc.reason}",
                    code="CLOSED_BEFORE_HELLO",
                ) from exc

            frame = json.loads(raw_message)
            ftype = frame.get("type")
            if ftype == "hello":
                self._apply_hello(frame)
                self._connected_event.set()
                await self._restart_heartbeat()
                return
            if ftype == "error":
                self._raise_from_error_frame(frame)
            if ftype == "close":
                self._raise_from_close_frame(frame)
            if ftype == "ping":
                await self._send_pong(frame.get("timestamp", int(time.time() * 1000)))

    def _apply_hello(self, frame: dict[str, Any]) -> None:
        self._connection_id = str(frame.get("connectionId") or "")
        self._cursor = frame.get("cursor")
        self._head_cursor = frame.get("headCursor")
        if frame.get("heartbeatSeconds") is not None:
            self._heartbeat_seconds = max(1, int(frame["heartbeatSeconds"]))
        self._max_in_flight_events = frame.get("maxInFlightEvents")
        self._max_frame_bytes = frame.get("maxFrameBytes")

    async def _teardown_socket(self) -> None:
        await self._cancel_heartbeat()
        self._connected_event.clear()
        ws = self._ws
        self._ws = None
        if ws is not None:
            try:
                await ws.close()
            except Exception:
                pass
        self._fail_pending(
            RetryableStreamError("Stream connection closed", code="DISCONNECTED")
        )

    async def _handle_fatal(self, exc: FatalStreamError) -> None:
        self._fatal_error = exc
        self._last_error = exc
        self._stopping = True
        self._fail_pending(exc)
        logger.error("Fatal webot.stream.v1 error (stopping reconnect): %s", exc)
        if self._on_fatal_error is not None:
            try:
                await _maybe_await(self._on_fatal_error(exc))
            except Exception:
                logger.exception("on_fatal_error callback failed")

    def _fail_pending(self, exc: Exception) -> None:
        for req_id, fut in list(self._pending_requests.items()):
            self._pending_requests.pop(req_id, None)
            if not fut.done():
                fut.set_exception(exc)
        for del_id, fut in list(self._pending_acks.items()):
            self._pending_acks.pop(del_id, None)
            if not fut.done():
                fut.set_exception(exc)

    async def _restart_heartbeat(self) -> None:
        await self._cancel_heartbeat()
        if self._stopping or self._ws is None or not self._connected_event.is_set():
            return
        self._heartbeat_task = asyncio.create_task(
            self._heartbeat_loop(), name="webot-stream-heartbeat"
        )

    async def _cancel_heartbeat(self) -> None:
        task = self._heartbeat_task
        self._heartbeat_task = None
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def _heartbeat_loop(self) -> None:
        while not self._stopping and self.is_connected:
            await asyncio.sleep(self._heartbeat_seconds)
            if self._stopping or not self.is_connected:
                break
            try:
                await self.send_ping()
            except Exception:
                break

    # ------------------------------------------------------------------
    # Frame Sending (strictly NO extra fields)
    # ------------------------------------------------------------------

    async def _send_frame(self, frame: dict[str, Any]) -> None:
        ws = self._ws
        if ws is None:
            raise RetryableStreamError("WebSocket is not connected", code="NOT_CONNECTED")
        payload = json.dumps(frame, separators=(",", ":"))
        async with self._send_lock:
            await ws.send(payload)

    async def send_ping(self, timestamp: int | None = None) -> None:
        ts = int(time.time() * 1000) if timestamp is None else timestamp
        frame = {
            "version": 1,
            "type": "ping",
            "connectionId": self._connection_id or "",
            "timestamp": ts,
        }
        await self._send_frame(frame)

    async def _send_pong(self, timestamp: Any) -> None:
        frame = {
            "version": 1,
            "type": "pong",
            "connectionId": self._connection_id or "",
            "timestamp": timestamp,
        }
        await self._send_frame(frame)

    async def send_ack(self, delivery_id: str, cursor: int | str) -> asyncio.Future[dict[str, Any]]:
        """Send strict ``ack`` frame and return a future resolved upon ``acked``."""
        loop = asyncio.get_running_loop()
        ack_future: asyncio.Future[dict[str, Any]] = loop.create_future()
        self._pending_acks[delivery_id] = ack_future
        frame = {
            "version": 1,
            "type": "ack",
            "connectionId": self._connection_id or "",
            "deliveryId": delivery_id,
            "cursor": cursor,
        }
        try:
            await self._send_frame(frame)
        except Exception:
            self._pending_acks.pop(delivery_id, None)
            raise
        return ack_future

    # ------------------------------------------------------------------
    # Frame Receiving & Dispatch
    # ------------------------------------------------------------------

    async def _read_loop(self) -> None:
        ws = self._ws
        if ws is None:
            return
        while not self._stopping:
            try:
                raw_message = await ws.recv()
            except ConnectionClosed as exc:
                if self._stopping:
                    return
                raise RetryableStreamError(
                    f"WebSocket closed: {exc.code} {exc.reason}",
                    code="WS_CLOSED",
                ) from exc

            frame = json.loads(raw_message)
            ftype = frame.get("type")

            if ftype == "ping":
                await self._send_pong(frame.get("timestamp", int(time.time() * 1000)))
            elif ftype == "pong":
                continue
            elif ftype == "hello":
                self._apply_hello(frame)
            elif ftype == "event":
                await self._handle_event_frame(frame)
            elif ftype == "acked":
                await self._handle_acked_frame(frame)
            elif ftype == "response":
                self._handle_response_frame(frame)
            elif ftype == "error":
                self._handle_error_frame(frame)
            elif ftype == "close":
                self._raise_from_close_frame(frame)
            else:
                logger.debug("Ignoring unknown frame type: %r", ftype)

    async def _handle_event_frame(self, frame: dict[str, Any]) -> None:
        delivery_id = str(frame.get("deliveryId") or "")
        cursor = frame.get("cursor")
        if cursor is not None:
            self._cursor = cursor

        if self._event_handler is not None:
            # Durable handoff MUST finish before emitting ack!
            await _maybe_await(self._event_handler(frame))

        if delivery_id and cursor is not None:
            await self.send_ack(delivery_id, cursor)

    async def _handle_acked_frame(self, frame: dict[str, Any]) -> None:
        delivery_id = str(frame.get("deliveryId") or "")
        cursor = frame.get("cursor")
        if cursor is not None:
            self._last_acked_cursor = cursor
        fut = self._pending_acks.pop(delivery_id, None)
        if fut is not None and not fut.done():
            fut.set_result(frame)
        if self._on_acked is not None:
            await _maybe_await(self._on_acked(frame))

    def _handle_response_frame(self, frame: dict[str, Any]) -> None:
        request_id = str(frame.get("requestId") or "")
        fut = self._pending_requests.pop(request_id, None)
        if fut is None or fut.done():
            return
        resp = RpcResponse(
            request_id=request_id,
            operation_id=str(frame.get("operationId") or ""),
            status=int(frame.get("status", 200)),
            headers=dict(frame.get("headers") or {}),
            body=frame.get("body"),
            body_base64=frame.get("bodyBase64"),
        )
        fut.set_result(resp)

    def _handle_error_frame(self, frame: dict[str, Any]) -> None:
        request_id = frame.get("requestId")
        code = str(frame.get("code") or "STREAM_ERROR")
        status = int(frame["status"]) if frame.get("status") is not None else None
        title = str(frame.get("title") or code)
        retryable = bool(frame.get("retryable", False))
        detail = str(frame["detail"]) if frame.get("detail") is not None else None

        if request_id and str(request_id) in self._pending_requests:
            fut = self._pending_requests.pop(str(request_id))
            if not fut.done():
                fut.set_exception(
                    StreamRpcError(
                        f"{code}: {title}",
                        code=code,
                        status=status,
                        retryable=retryable,
                        detail=detail,
                    )
                )
            return

        if _is_fatal_status_or_code(status, code, retryable):
            raise FatalStreamError(
                f"{code}: {title}",
                code=code,
                status=status,
                detail=detail,
            )
        raise RetryableStreamError(
            f"{code}: {title}",
            code=code,
            status=status,
            detail=detail,
        )

    def _raise_from_error_frame(self, frame: dict[str, Any]) -> None:
        code = str(frame.get("code") or "STREAM_ERROR")
        status = int(frame["status"]) if frame.get("status") is not None else None
        title = str(frame.get("title") or code)
        retryable = bool(frame.get("retryable", False))
        detail = str(frame["detail"]) if frame.get("detail") is not None else None
        if _is_fatal_status_or_code(status, code, retryable):
            raise FatalStreamError(
                f"{code}: {title}",
                code=code,
                status=status,
                detail=detail,
            )
        raise RetryableStreamError(
            f"{code}: {title}",
            code=code,
            status=status,
            detail=detail,
        )

    def _raise_from_close_frame(self, frame: dict[str, Any]) -> None:
        raw_code = frame.get("code")
        code = str(raw_code) if raw_code is not None else "CLOSED"
        reason = str(frame.get("reason") or code)
        retryable = bool(frame.get("retryable", False))
        status: int | None = None
        if isinstance(raw_code, int):
            status = raw_code
        retry_after_ms = (
            int(frame["retryAfterMs"])
            if frame.get("retryAfterMs") is not None
            else None
        )
        if _is_fatal_status_or_code(status, code, retryable):
            raise FatalStreamError(
                f"Stream closed ({code}): {reason}",
                code=code,
                status=status,
                detail=reason,
            )
        self._reconnect_delay_override_ms = retry_after_ms
        raise RetryableStreamError(
            f"Stream closed ({code}): {reason}",
            code=code,
            status=status,
            retry_after_ms=retry_after_ms,
            detail=reason,
        )

    # ------------------------------------------------------------------
    # Generic RPC Request / Response
    # ------------------------------------------------------------------

    def _base_path(self) -> dict[str, str]:
        return {
            "deviceId": self.config.device_id,
            "accountId": self.config.account_id,
        }

    async def rpc(
        self,
        operation_id: str,
        *,
        path: dict[str, Any] | None = None,
        query: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        body: dict[str, Any] | None = None,
        timeout: float | None = None,
    ) -> RpcResponse:
        """Send a strict ``request`` frame and await the correlated ``response``."""
        if not self.is_connected:
            await self.wait_connected(timeout=self.config.connect_timeout_s)

        request_id = uuid.uuid4().hex
        req_headers: dict[str, str] = {}
        if headers:
            for key in ("contentType", "ifMatch"):
                if key in headers and headers[key] is not None:
                    req_headers[key] = str(headers[key])
        if body is not None and "contentType" not in req_headers:
            req_headers["contentType"] = "application/json"

        frame: dict[str, Any] = {
            "version": 1,
            "type": "request",
            "requestId": request_id,
            "operationId": operation_id,
            "path": path if path is not None else self._base_path(),
            "query": query if query is not None else {},
            "headers": req_headers,
        }
        if body is not None:
            frame["body"] = body

        loop = asyncio.get_running_loop()
        fut: asyncio.Future[RpcResponse] = loop.create_future()
        self._pending_requests[request_id] = fut

        try:
            await self._send_frame(frame)
            effective_timeout = (
                self.config.request_timeout_s if timeout is None else timeout
            )
            return await asyncio.wait_for(fut, timeout=effective_timeout)
        finally:
            self._pending_requests.pop(request_id, None)

    # ------------------------------------------------------------------
    # Profile & Directory Lists
    # ------------------------------------------------------------------

    async def read_self_profile(self) -> RpcResponse:
        return await self.rpc("readWechatSelfProfileOnDevice", path=self._base_path())

    async def query_saved_conversations(self) -> RpcResponse:
        return await self.rpc("querySavedConversationsOnDevice", path=self._base_path())

    async def query_saved_contacts(self) -> RpcResponse:
        return await self.rpc("querySavedContactsOnDevice", path=self._base_path())

    async def query_saved_chat_rooms(self) -> RpcResponse:
        return await self.rpc("querySavedChatRoomsOnDevice", path=self._base_path())

    async def query_saved_chat_room_members(self, group_id: str) -> RpcResponse:
        path = {**self._base_path(), "groupId": group_id}
        return await self.rpc("querySavedChatRoomMembersOnDevice", path=path)

    # ------------------------------------------------------------------
    # Outbound Text & Polling (NEVER mint a new operationId on UNKNOWN!)
    # ------------------------------------------------------------------

    async def send_text_once(
        self,
        operation_id: str,
        peer: str,
        text: str,
        mentions: list[str] | None = None,
    ) -> RpcResponse:
        body: dict[str, Any] = {
            "operationId": operation_id,
            "peer": peer,
            "text": text,
        }
        if mentions:
            body["mentions"] = list(mentions)
        return await self.rpc("sendTextOnceOnDevice", path=self._base_path(), body=body)

    async def read_text_operation(self, operation_id: str) -> RpcResponse:
        path = {**self._base_path(), "operationId": operation_id}
        return await self.rpc("readTextOperationOnDevice", path=path)

    async def send_text_and_poll(
        self,
        peer: str,
        text: str,
        *,
        operation_id: str | None = None,
        mentions: list[str] | None = None,
        on_submitted: Callable[[str, str], Awaitable[None] | None] | None = None,
    ) -> SendResult:
        op_id = operation_id or uuid.uuid4().hex
        return await self._send_and_poll(
            op_id=op_id,
            send_fn=lambda: self.send_text_once(op_id, peer, text, mentions=mentions),
            read_fn=lambda: self.read_text_operation(op_id),
            on_submitted=on_submitted,
        )

    # ------------------------------------------------------------------
    # Outbound Image
    # ------------------------------------------------------------------

    async def upload_image_asset(self, media_id: str, data: bytes) -> RpcResponse:
        body = {
            "mediaId": media_id,
            "data": base64.b64encode(data).decode("ascii"),
        }
        return await self.rpc("uploadImageAssetOnDevice", path=self._base_path(), body=body)

    async def send_image(
        self, operation_id: str, media_id: str, peer: str
    ) -> RpcResponse:
        body = {"operationId": operation_id, "mediaId": media_id, "peer": peer}
        return await self.rpc("sendImageOnDevice", path=self._base_path(), body=body)

    async def read_image_operation(self, operation_id: str) -> RpcResponse:
        path = {**self._base_path(), "operationId": operation_id}
        return await self.rpc("readImageOperationOnDevice", path=path)

    async def send_image_and_poll(
        self,
        peer: str,
        data: bytes,
        *,
        media_id: str | None = None,
        operation_id: str | None = None,
        on_submitted: Callable[[str, str], Awaitable[None] | None] | None = None,
    ) -> SendResult:
        m_id = media_id or f"img_{uuid.uuid4().hex}"
        op_id = operation_id or uuid.uuid4().hex
        await self.upload_image_asset(m_id, data)
        return await self._send_and_poll(
            op_id=op_id,
            send_fn=lambda: self.send_image(op_id, m_id, peer),
            read_fn=lambda: self.read_image_operation(op_id),
            on_submitted=on_submitted,
        )

    # ------------------------------------------------------------------
    # Outbound Voice
    # ------------------------------------------------------------------

    async def upload_voice_asset(
        self, media_id: str, data: bytes, duration_ms: int
    ) -> RpcResponse:
        body = {
            "mediaId": media_id,
            "data": base64.b64encode(data).decode("ascii"),
            "durationMs": int(duration_ms),
        }
        return await self.rpc("uploadVoiceAssetOnDevice", path=self._base_path(), body=body)

    async def send_voice(
        self, operation_id: str, media_id: str, peer: str
    ) -> RpcResponse:
        body = {"operationId": operation_id, "mediaId": media_id, "peer": peer}
        return await self.rpc("sendVoiceOnDevice", path=self._base_path(), body=body)

    async def read_voice_operation(self, operation_id: str) -> RpcResponse:
        path = {**self._base_path(), "operationId": operation_id}
        return await self.rpc("readVoiceOperationOnDevice", path=path)

    async def send_voice_and_poll(
        self,
        peer: str,
        data: bytes,
        duration_ms: int,
        *,
        media_id: str | None = None,
        operation_id: str | None = None,
        on_submitted: Callable[[str, str], Awaitable[None] | None] | None = None,
    ) -> SendResult:
        m_id = media_id or f"voc_{uuid.uuid4().hex}"
        op_id = operation_id or uuid.uuid4().hex
        await self.upload_voice_asset(m_id, data, duration_ms)
        return await self._send_and_poll(
            op_id=op_id,
            send_fn=lambda: self.send_voice(op_id, m_id, peer),
            read_fn=lambda: self.read_voice_operation(op_id),
            on_submitted=on_submitted,
        )

    # ------------------------------------------------------------------
    # Outbound Video (chunked)
    # ------------------------------------------------------------------

    async def begin_video_asset(
        self,
        media_id: str,
        video_length: int,
        thumbnail_length: int,
        duration_ms: int,
        expected_video_sha256: str,
        expected_thumbnail_sha256: str,
    ) -> RpcResponse:
        body = {
            "mediaId": media_id,
            "videoLength": int(video_length),
            "thumbnailLength": int(thumbnail_length),
            "durationMs": int(duration_ms),
            "expectedVideoSha256": expected_video_sha256,
            "expectedThumbnailSha256": expected_thumbnail_sha256,
        }
        return await self.rpc("beginVideoAssetOnDevice", path=self._base_path(), body=body)

    async def append_video_asset_chunk(
        self,
        media_id: str,
        part: str,
        offset: int,
        revision: int,
        data: bytes,
    ) -> RpcResponse:
        if part not in ("VIDEO", "THUMBNAIL"):
            raise ValueError(f"part must be 'VIDEO' or 'THUMBNAIL', got {part!r}")
        path = {**self._base_path(), "mediaId": media_id}
        body = {
            "part": part,
            "offset": int(offset),
            "revision": int(revision),
            "data": base64.b64encode(data).decode("ascii"),
        }
        return await self.rpc("appendVideoAssetChunkOnDevice", path=path, body=body)

    async def complete_video_asset(self, media_id: str, revision: int) -> RpcResponse:
        path = {**self._base_path(), "mediaId": media_id}
        body = {"revision": int(revision)}
        return await self.rpc("completeVideoAssetOnDevice", path=path, body=body)

    async def send_video(
        self, operation_id: str, media_id: str, peer: str
    ) -> RpcResponse:
        body = {"operationId": operation_id, "mediaId": media_id, "peer": peer}
        return await self.rpc("sendVideoOnDevice", path=self._base_path(), body=body)

    async def read_video_operation(self, operation_id: str) -> RpcResponse:
        path = {**self._base_path(), "operationId": operation_id}
        return await self.rpc("readVideoOperationOnDevice", path=path)

    async def upload_and_send_video(
        self,
        peer: str,
        video_bytes: bytes,
        thumbnail_bytes: bytes,
        duration_ms: int,
        *,
        media_id: str | None = None,
        operation_id: str | None = None,
        on_submitted: Callable[[str, str], Awaitable[None] | None] | None = None,
    ) -> SendResult:
        m_id = media_id or f"vid_{uuid.uuid4().hex}"
        op_id = operation_id or uuid.uuid4().hex
        begin_resp = await self.begin_video_asset(
            media_id=m_id,
            video_length=len(video_bytes),
            thumbnail_length=len(thumbnail_bytes),
            duration_ms=duration_ms,
            expected_video_sha256=_sha256_hex(video_bytes),
            expected_thumbnail_sha256=_sha256_hex(thumbnail_bytes),
        )
        revision = _extract_revision(begin_resp.body, 0)
        chunk_size = self.config.chunk_size_bytes

        for part_name, payload in (
            ("VIDEO", video_bytes),
            ("THUMBNAIL", thumbnail_bytes),
        ):
            offset = 0
            while offset < len(payload):
                chunk = payload[offset : offset + chunk_size]
                append_resp = await self.append_video_asset_chunk(
                    media_id=m_id,
                    part=part_name,
                    offset=offset,
                    revision=revision,
                    data=chunk,
                )
                revision = _extract_revision(append_resp.body, revision + 1)
                offset += len(chunk)

        await self.complete_video_asset(m_id, revision)
        return await self._send_and_poll(
            op_id=op_id,
            send_fn=lambda: self.send_video(op_id, m_id, peer),
            read_fn=lambda: self.read_video_operation(op_id),
            on_submitted=on_submitted,
        )

    # ------------------------------------------------------------------
    # Outbound File (chunked)
    # ------------------------------------------------------------------

    async def begin_file_asset(
        self,
        media_id: str,
        file_name: str,
        byte_length: int,
        expected_sha256: str,
    ) -> RpcResponse:
        body = {
            "mediaId": media_id,
            "fileName": file_name,
            "byteLength": int(byte_length),
            "expectedSha256": expected_sha256,
        }
        return await self.rpc("beginFileAssetOnDevice", path=self._base_path(), body=body)

    async def append_file_asset_chunk(
        self,
        media_id: str,
        offset: int,
        revision: int,
        data: bytes,
    ) -> RpcResponse:
        path = {**self._base_path(), "mediaId": media_id}
        body = {
            "offset": int(offset),
            "revision": int(revision),
            "data": base64.b64encode(data).decode("ascii"),
        }
        return await self.rpc("appendFileAssetChunkOnDevice", path=path, body=body)

    async def complete_file_asset(self, media_id: str, revision: int) -> RpcResponse:
        path = {**self._base_path(), "mediaId": media_id}
        body = {"revision": int(revision)}
        return await self.rpc("completeFileAssetOnDevice", path=path, body=body)

    async def send_file(
        self, operation_id: str, media_id: str, peer: str
    ) -> RpcResponse:
        body = {"operationId": operation_id, "mediaId": media_id, "peer": peer}
        return await self.rpc("sendFileOnDevice", path=self._base_path(), body=body)

    async def read_file_operation(self, operation_id: str) -> RpcResponse:
        path = {**self._base_path(), "operationId": operation_id}
        return await self.rpc("readFileOperationOnDevice", path=path)

    async def upload_and_send_file(
        self,
        peer: str,
        file_name: str,
        file_bytes: bytes,
        *,
        media_id: str | None = None,
        operation_id: str | None = None,
        on_submitted: Callable[[str, str], Awaitable[None] | None] | None = None,
    ) -> SendResult:
        m_id = media_id or f"fil_{uuid.uuid4().hex}"
        op_id = operation_id or uuid.uuid4().hex
        begin_resp = await self.begin_file_asset(
            media_id=m_id,
            file_name=file_name,
            byte_length=len(file_bytes),
            expected_sha256=_sha256_hex(file_bytes),
        )
        revision = _extract_revision(begin_resp.body, 0)
        chunk_size = self.config.chunk_size_bytes

        offset = 0
        while offset < len(file_bytes):
            chunk = file_bytes[offset : offset + chunk_size]
            append_resp = await self.append_file_asset_chunk(
                media_id=m_id,
                offset=offset,
                revision=revision,
                data=chunk,
            )
            revision = _extract_revision(append_resp.body, revision + 1)
            offset += len(chunk)

        await self.complete_file_asset(m_id, revision)
        return await self._send_and_poll(
            op_id=op_id,
            send_fn=lambda: self.send_file(op_id, m_id, peer),
            read_fn=lambda: self.read_file_operation(op_id),
            on_submitted=on_submitted,
        )

    # ------------------------------------------------------------------
    # Inbound Media Download
    # ------------------------------------------------------------------

    async def _download_media(self, operation_id: str, server_id: str) -> bytes:
        path = {**self._base_path(), "serverId": server_id}
        resp = await self.rpc(operation_id, path=path)
        if resp.status >= 400:
            raise StreamRpcError(
                f"{operation_id} failed with status {resp.status}",
                code=f"HTTP_{resp.status}",
                status=resp.status,
                retryable=resp.status >= 500,
            )
        if not resp.body_base64:
            raise StreamRpcError(
                f"{operation_id} response missing bodyBase64",
                code="MISSING_BODY_BASE64",
                status=resp.status,
                retryable=False,
            )
        return base64.b64decode(resp.body_base64, validate=True)

    async def download_chat_image(self, server_id: str) -> bytes:
        return await self._download_media("downloadChatImageFileOnDevice", server_id)

    async def download_chat_voice(self, server_id: str) -> bytes:
        return await self._download_media("downloadChatVoiceFileOnDevice", server_id)

    async def download_chat_video(self, server_id: str) -> bytes:
        return await self._download_media("downloadChatVideoFileOnDevice", server_id)

    async def download_chat_file(self, server_id: str) -> bytes:
        return await self._download_media("downloadChatFileFileOnDevice", server_id)

    # ------------------------------------------------------------------
    # Shared Idempotent Polling Loop
    # ------------------------------------------------------------------

    async def _send_and_poll(
        self,
        *,
        op_id: str,
        send_fn: Callable[[], Awaitable[RpcResponse]],
        read_fn: Callable[[], Awaitable[RpcResponse]],
        on_submitted: Callable[[str, str], Awaitable[None] | None] | None = None,
    ) -> SendResult:
        """Submit once and poll using the SAME ``operationId`` on ambiguous states."""
        last_resp: RpcResponse | None = None
        state = "UNKNOWN"
        attempts = 0

        try:
            resp = await send_fn()
            last_resp = resp
            if resp.status >= 400:
                if resp.status in (400, 401, 403, 404, 422):
                    return SendResult(
                        operation_id=op_id,
                        state="FAILED",
                        response=resp,
                        side_effect_possible=False,
                        attempts=1,
                    )
                state = "UNKNOWN"
            else:
                state = _extract_state(resp.body, default="QUEUED")
        except (TimeoutError, RetryableStreamError, ConnectionClosed) as exc:
            logger.warning(
                "Send operation %s timed out or dropped (%s); polling with SAME operationId",
                op_id,
                exc,
            )
            state = "UNKNOWN"
        except StreamRpcError as exc:
            if not exc.retryable and exc.status in (400, 401, 403, 404, 422):
                return SendResult(
                    operation_id=op_id,
                    state="FAILED",
                    response=None,
                    side_effect_possible=False,
                    attempts=1,
                )
            state = "UNKNOWN"

        if on_submitted is not None:
            await _maybe_await(on_submitted(op_id, state))

        if state in TERMINAL_SUCCESS_STATES:
            return SendResult(
                operation_id=op_id,
                state=state,
                response=last_resp,
                side_effect_possible=False,
                attempts=1,
            )
        if state in TERMINAL_FAILURE_STATES:
            return SendResult(
                operation_id=op_id,
                state=state,
                response=last_resp,
                side_effect_possible=False,
                attempts=1,
            )

        poll_delay_s = self.config.poll_interval_ms / 1000.0
        for attempt in range(1, self.config.poll_max_attempts + 1):
            attempts = attempt
            if poll_delay_s > 0:
                await asyncio.sleep(poll_delay_s)
            try:
                poll_resp = await read_fn()
                last_resp = poll_resp
                state = _extract_state(poll_resp.body, default="UNKNOWN")
            except (TimeoutError, RetryableStreamError, ConnectionClosed, StreamRpcError) as exc:
                logger.debug(
                    "Poll attempt %d for operation %s failed (%s)",
                    attempt,
                    op_id,
                    exc,
                )
                state = "UNKNOWN"
                continue

            if state in TERMINAL_SUCCESS_STATES:
                return SendResult(
                    operation_id=op_id,
                    state=state,
                    response=last_resp,
                    side_effect_possible=False,
                    attempts=attempts + 1,
                )
            if state in TERMINAL_FAILURE_STATES:
                return SendResult(
                    operation_id=op_id,
                    state=state,
                    response=last_resp,
                    side_effect_possible=False,
                    attempts=attempts + 1,
                )

        # Exhausted retries while state remains non-terminal / ambiguous
        return SendResult(
            operation_id=op_id,
            state=state if state in AMBIGUOUS_OR_PENDING_STATES else "UNKNOWN",
            response=last_resp,
            side_effect_possible=True,
            attempts=attempts + 1,
        )


def _extract_state(body: Any, *, default: str) -> str:
    if isinstance(body, dict) and body.get("state") is not None:
        return str(body["state"]).upper()
    return default


def _extract_revision(body: Any, default: int) -> int:
    if isinstance(body, dict) and body.get("revision") is not None:
        return int(body["revision"])
    return default
