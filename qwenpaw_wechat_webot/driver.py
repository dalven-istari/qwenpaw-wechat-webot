"""QwenPaw SDK 1.2.0 channel driver for WeChat WebOT."""

from __future__ import annotations

import inspect
import logging
import uuid
from collections.abc import Awaitable, Callable
from typing import Any

from qwenpaw_wechat_webot.compat import (
    ChannelDeliveryError,
    ChannelDriver,
    DeliveryContext,
    InboundEvent,
    ManageRequest,
    ManageResponse,
    OutboundMessage,
)
from qwenpaw_wechat_webot.config import WebotConfig
from qwenpaw_wechat_webot.normalize import EventDeduplicator, normalize_event
from qwenpaw_wechat_webot.stream_client import (
    TERMINAL_FAILURE_STATES,
    FatalStreamError,
    SendResult,
    StreamError,
    WebotStreamClient,
)

logger = logging.getLogger(__name__)

InboundCallback = Callable[[InboundEvent], Awaitable[None] | None]
FatalCallback = Callable[[FatalStreamError], Awaitable[None] | None]


async def _call_maybe_async(func: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    result = func(*args, **kwargs)
    if inspect.isawaitable(result):
        return await result
    return result


class WeChatWebotDriver(ChannelDriver):
    """QwenPaw channel driver backed by ``webot.stream.v1``."""

    channel_key = "wechat_webot"

    def __init__(
        self,
        config: WebotConfig | dict[str, Any],
        *,
        on_event: InboundCallback | None = None,
        on_fatal_error: FatalCallback | None = None,
        deduplicator: EventDeduplicator | None = None,
    ) -> None:
        self.config = (
            config if isinstance(config, WebotConfig) else WebotConfig.from_dict(config)
        )
        self._on_event = on_event
        self._on_fatal_error = on_fatal_error
        self._deduplicator = deduplicator or EventDeduplicator()
        self._self_id: str | None = None
        self._self_names: tuple[str, ...] = ()
        self.client = WebotStreamClient(
            self.config,
            event_handler=self._handle_stream_event,
            on_fatal_error=self._on_fatal_error,
        )

    @property
    def self_id(self) -> str | None:
        return self._self_id

    @property
    def self_names(self) -> tuple[str, ...]:
        return self._self_names

    async def start(self) -> None:
        """Connect to ``webot.stream.v1`` and refresh the account's self profile."""
        await self.client.start(auto_reconnect=True)
        await self._refresh_self_profile()

    async def stop(self) -> None:
        """Gracefully shut down the stream connection."""
        await self.client.stop()

    async def _refresh_self_profile(self) -> None:
        try:
            resp = await self.client.read_self_profile()
        except Exception as exc:
            logger.warning("Failed to fetch self profile on start: %s", exc)
            return
        if resp.status >= 400 or not isinstance(resp.body, dict):
            return
        profile = resp.body
        self._self_id = (
            _first_nonempty(profile, "wxid", "userId", "userName", "id")
            or self._self_id
        )
        names = [
            n
            for n in (
                _first_nonempty(profile, "nickname"),
                _first_nonempty(profile, "displayName"),
                _first_nonempty(profile, "alias"),
            )
            if n
        ]
        self._self_names = tuple(dict.fromkeys(names))

    async def _handle_stream_event(self, frame: dict[str, Any]) -> None:
        events = frame.get("events")
        if not isinstance(events, list):
            return
        for raw_event in events:
            if not isinstance(raw_event, dict):
                continue
            normalized = normalize_event(
                raw_event,
                device_id=self.config.device_id,
                account_id=self.config.account_id,
                self_id=self._self_id,
                self_names=self._self_names,
                group_require_mention=self.config.group_require_mention,
                deduplicator=self._deduplicator,
            )
            if normalized is not None and self._on_event is not None:
                await _call_maybe_async(self._on_event, normalized)

    async def resolve_target(self, target: str) -> str:
        """Resolve a target identifier or display name into a canonical WeChat peer."""
        cleaned = target.strip()
        if not cleaned:
            raise ValueError("Target must be a non-empty string")

        # Direct canonical IDs bypass directory lookup
        if (
            cleaned.endswith("@chatroom")
            or cleaned.startswith("wxid_")
            or cleaned.startswith("gh_")
            or cleaned == "filehelper"
        ):
            return cleaned

        lowered = cleaned.lower()
        for query_fn in (
            self.client.query_saved_conversations,
            self.client.query_saved_contacts,
            self.client.query_saved_chat_rooms,
        ):
            resp = await query_fn()
            if resp.status >= 400:
                continue
            items = _extract_list_items(resp.body)
            for item in items:
                item_id = _first_nonempty(
                    item, "conversationId", "peer", "wxid", "userName", "groupId", "id"
                )
                if not item_id:
                    continue
                if item_id.lower() == lowered:
                    return item_id
                for field_name in ("remark", "nickname", "displayName", "name", "alias"):
                    val = _first_nonempty(item, field_name)
                    if val and val.lower() == lowered:
                        return item_id

        # Fall back to returning the provided identifier if it looks like an ID
        return cleaned

    async def send(
        self,
        message: OutboundMessage,
        context: DeliveryContext | None = None,
    ) -> dict[str, Any]:
        """Deliver an outbound message with durable step tracking and safe polling."""
        peer = await self.resolve_target(message.target)
        operation_id = message.operation_id or uuid.uuid4().hex
        media_type = (message.media_type or "text").lower()

        async def _prepare(step: str, payload: dict[str, Any]) -> None:
            if context is not None:
                await _call_maybe_async(
                    context.prepare_step,
                    step,
                    idempotency_key=operation_id,
                    payload=payload,
                )

        async def _progress(
            step: str, state: str, detail: dict[str, Any] | None = None
        ) -> None:
            if context is not None:
                await _call_maybe_async(
                    context.record_progress,
                    step,
                    state=state,
                    external_id=operation_id,
                    detail=detail or {},
                )

        async def _on_submitted(op_id: str, state: str) -> None:
            await _progress(f"send_{media_type}", state, {"operationId": op_id, "peer": peer})

        if media_type == "text":
            if message.text is None:
                raise ValueError("OutboundMessage.text is required for text delivery")
            await _prepare(
                "send_text",
                {"operationId": operation_id, "peer": peer},
            )
            result = await self.client.send_text_and_poll(
                peer,
                message.text,
                operation_id=operation_id,
                mentions=message.mentions or None,
                on_submitted=_on_submitted,
            )
        elif media_type == "image":
            if message.media_bytes is None:
                raise ValueError("OutboundMessage.media_bytes is required for image delivery")
            media_id = message.media_id or f"img_{uuid.uuid4().hex}"
            await _prepare(
                "send_image",
                {"operationId": operation_id, "mediaId": media_id, "peer": peer},
            )
            result = await self.client.send_image_and_poll(
                peer,
                message.media_bytes,
                media_id=media_id,
                operation_id=operation_id,
                on_submitted=_on_submitted,
            )
        elif media_type == "voice":
            if message.media_bytes is None:
                raise ValueError("OutboundMessage.media_bytes is required for voice delivery")
            duration_ms = int(message.duration_ms or 0)
            media_id = message.media_id or f"voc_{uuid.uuid4().hex}"
            await _prepare(
                "send_voice",
                {
                    "operationId": operation_id,
                    "mediaId": media_id,
                    "peer": peer,
                    "durationMs": duration_ms,
                },
            )
            result = await self.client.send_voice_and_poll(
                peer,
                message.media_bytes,
                duration_ms,
                media_id=media_id,
                operation_id=operation_id,
                on_submitted=_on_submitted,
            )
        elif media_type == "video":
            if message.media_bytes is None or message.thumbnail_bytes is None:
                raise ValueError(
                    "OutboundMessage.media_bytes and thumbnail_bytes are required for video delivery"
                )
            duration_ms = int(message.duration_ms or 0)
            media_id = message.media_id or f"vid_{uuid.uuid4().hex}"
            await _prepare(
                "send_video",
                {
                    "operationId": operation_id,
                    "mediaId": media_id,
                    "peer": peer,
                    "durationMs": duration_ms,
                },
            )
            result = await self.client.upload_and_send_video(
                peer,
                message.media_bytes,
                message.thumbnail_bytes,
                duration_ms,
                media_id=media_id,
                operation_id=operation_id,
                on_submitted=_on_submitted,
            )
        elif media_type == "file":
            if message.media_bytes is None or not message.file_name:
                raise ValueError(
                    "OutboundMessage.media_bytes and file_name are required for file delivery"
                )
            media_id = message.media_id or f"fil_{uuid.uuid4().hex}"
            await _prepare(
                "send_file",
                {
                    "operationId": operation_id,
                    "mediaId": media_id,
                    "peer": peer,
                    "fileName": message.file_name,
                },
            )
            result = await self.client.upload_and_send_file(
                peer,
                message.file_name,
                message.media_bytes,
                media_id=media_id,
                operation_id=operation_id,
                on_submitted=_on_submitted,
            )
        else:
            raise ValueError(f"Unsupported media_type: {media_type!r}")

        await _progress(
            f"send_{media_type}",
            result.state,
            {
                "operationId": result.operation_id,
                "peer": peer,
                "attempts": result.attempts,
                "sideEffectPossible": result.side_effect_possible,
            },
        )
        self._raise_if_undelivered(result)

        return {
            "operationId": result.operation_id,
            "state": result.state,
            "peer": peer,
            "mediaType": media_type,
            "attempts": result.attempts,
        }

    @staticmethod
    def _raise_if_undelivered(result: SendResult) -> None:
        if result.side_effect_possible:
            raise ChannelDeliveryError(
                f"Delivery outcome is {result.state} for operation {result.operation_id}; "
                "side effect may already have occurred. Do NOT retry with a new operationId.",
                side_effect_possible=True,
                code=result.state,
                retryable=False,
            )
        if result.state in TERMINAL_FAILURE_STATES:
            raise ChannelDeliveryError(
                f"Delivery failed with state {result.state} for operation {result.operation_id}",
                side_effect_possible=False,
                code=result.state,
                retryable=False,
            )

    async def download_media(self, media_type: str, server_id: str) -> bytes:
        """Download inbound chat media bytes by ``media_type`` and ``server_id``."""
        kind = media_type.lower()
        if kind == "image":
            return await self.client.download_chat_image(server_id)
        if kind == "voice":
            return await self.client.download_chat_voice(server_id)
        if kind == "video":
            return await self.client.download_chat_video(server_id)
        if kind == "file":
            return await self.client.download_chat_file(server_id)
        raise ValueError(f"Unsupported media_type for download: {media_type!r}")

    @staticmethod
    async def manage(request: ManageRequest) -> ManageResponse:
        """Handle control-plane actions such as ``connection.verify``."""
        if request.action != "connection.verify":
            return ManageResponse(
                ok=False,
                action=request.action,
                error=f"Unsupported manage action: {request.action}",
                code="UNSUPPORTED_ACTION",
            )

        try:
            config = WebotConfig.from_dict(request.config)
        except Exception as exc:
            return ManageResponse(
                ok=False,
                action=request.action,
                error=str(exc),
                code="INVALID_CONFIG",
            )

        client = WebotStreamClient(config)
        try:
            await client.start(auto_reconnect=False)
            resp = await client.read_self_profile()
            if resp.status >= 400:
                return ManageResponse(
                    ok=False,
                    action=request.action,
                    error=f"readWechatSelfProfileOnDevice returned status {resp.status}",
                    code=f"HTTP_{resp.status}",
                    status=resp.status,
                )
            return ManageResponse(
                ok=True,
                action=request.action,
                data={
                    "deviceId": config.device_id,
                    "accountId": config.account_id,
                    "profile": resp.body,
                },
            )
        except StreamError as exc:
            return ManageResponse(
                ok=False,
                action=request.action,
                error=str(exc),
                code=exc.code,
                status=exc.status,
            )
        except Exception as exc:
            return ManageResponse(
                ok=False,
                action=request.action,
                error=str(exc),
                code="VERIFY_FAILED",
            )
        finally:
            await client.stop()


def _first_nonempty(data: dict[str, Any], *keys: str) -> str | None:
    for key in keys:
        val = data.get(key)
        if val is not None:
            text = str(val).strip()
            if text:
                return text
    return None


def _extract_list_items(body: Any) -> list[dict[str, Any]]:
    if isinstance(body, list):
        return [x for x in body if isinstance(x, dict)]
    if isinstance(body, dict):
        for key in ("items", "list", "conversations", "contacts", "chatRooms", "rooms", "data"):
            candidate = body.get(key)
            if isinstance(candidate, list):
                return [x for x in candidate if isinstance(x, dict)]
    return []
