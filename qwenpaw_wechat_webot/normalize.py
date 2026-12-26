"""Event normalization, @mention gating, quote parsing, and deduplication."""

from __future__ import annotations

import re
from collections import OrderedDict
from collections.abc import Iterable
from typing import Any

from qwenpaw_wechat_webot.compat import InboundEvent

GROUP_SUFFIX = "@chatroom"
AT_ALL_TOKENS = frozenset({"notify@all", "all"})


class EventDeduplicator:
    """Bounded FIFO deduplicator keyed by ``eventId`` and ``serverId``."""

    def __init__(self, max_size: int = 10_000) -> None:
        if max_size < 1:
            raise ValueError("max_size must be >= 1")
        self._max_size = max_size
        self._seen: OrderedDict[str, None] = OrderedDict()

    def is_duplicate(self, event_id: str | None, server_id: str | None) -> bool:
        keys = self._keys(event_id, server_id)
        return any(k in self._seen for k in keys)

    def mark_seen(self, event_id: str | None, server_id: str | None) -> None:
        for key in self._keys(event_id, server_id):
            if key in self._seen:
                self._seen.move_to_end(key)
            else:
                self._seen[key] = None
                while len(self._seen) > self._max_size:
                    self._seen.popitem(last=False)

    def check_and_mark(self, event_id: str | None, server_id: str | None) -> bool:
        """Return True if already seen; otherwise record and return False."""
        if self.is_duplicate(event_id, server_id):
            return True
        self.mark_seen(event_id, server_id)
        return False

    @staticmethod
    def _keys(event_id: str | None, server_id: str | None) -> list[str]:
        keys: list[str] = []
        if event_id:
            keys.append(f"ev:{event_id}")
        if server_id:
            keys.append(f"sv:{server_id}")
        return keys


def is_group_conversation(conversation_id: str) -> bool:
    """Return True when ``conversation_id`` identifies a WeChat ``@chatroom`` group."""
    return conversation_id.lower().endswith(GROUP_SUFFIX)


def _as_str(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def extract_mentions(raw: dict[str, Any]) -> list[str]:
    """Extract mentioned user identifiers from an inbound event payload."""
    source = raw.get("mentions")
    if source is None:
        source = raw.get("atUserList")
    if source is None and isinstance(raw.get("message"), dict):
        source = raw["message"].get("mentions") or raw["message"].get("atUserList")

    if not source:
        return []

    if isinstance(source, str):
        return [item.strip() for item in source.split(",") if item.strip()]

    result: list[str] = []
    if isinstance(source, list):
        for item in source:
            if isinstance(item, str):
                stripped = item.strip()
                if stripped:
                    result.append(stripped)
            elif isinstance(item, dict):
                candidate = (
                    _as_str(item.get("wxid"))
                    or _as_str(item.get("userId"))
                    or _as_str(item.get("userName"))
                    or _as_str(item.get("id"))
                )
                if candidate:
                    result.append(candidate)
    return list(dict.fromkeys(result))


def is_self_mentioned(
    raw: dict[str, Any],
    text: str,
    mentions: list[str],
    *,
    self_id: str | None = None,
    self_names: Iterable[str] = (),
) -> bool:
    """Determine whether the bot account was explicitly @mentioned."""
    if raw.get("mentionedSelf") is True or raw.get("isAtMe") is True:
        return True
    if raw.get("atAll") is True:
        return True

    lowered_mentions = {m.lower() for m in mentions}
    if lowered_mentions & AT_ALL_TOKENS:
        return True
    if self_id and self_id.lower() in lowered_mentions:
        return True

    tokens: list[str] = []
    if self_id:
        tokens.append(self_id)
    for name in self_names:
        cleaned = name.strip()
        if cleaned:
            tokens.append(cleaned)

    if text and tokens:
        for token in tokens:
            pattern = re.compile(
                rf"(?<![\w.-])@{re.escape(token)}(?:[\s\u2005,.:;!?\uff0c\u3002]|$)",
                re.IGNORECASE,
            )
            if pattern.search(text):
                return True
    return False


def extract_quote(raw: dict[str, Any]) -> dict[str, Any] | None:
    """Normalize quoted/replied message context if present."""
    for key in ("quote", "quotedMessage", "referMsg", "replyTo"):
        candidate = raw.get(key)
        if isinstance(candidate, dict):
            return {
                "serverId": _as_str(
                    candidate.get("serverId")
                    or candidate.get("msgId")
                    or candidate.get("id")
                ),
                "senderId": _as_str(
                    candidate.get("senderId")
                    or candidate.get("fromUser")
                    or candidate.get("sender")
                ),
                "text": _as_str(candidate.get("text") or candidate.get("content")),
                "type": _as_str(candidate.get("type") or candidate.get("messageType")),
            }
        if isinstance(candidate, str) and candidate.strip():
            return {
                "serverId": candidate.strip(),
                "senderId": None,
                "text": None,
                "type": None,
            }
    return None


def extract_media(raw: dict[str, Any]) -> dict[str, Any] | None:
    """Normalize inbound media metadata if present."""
    media = raw.get("media")
    if isinstance(media, dict):
        return {
            "type": _as_str(media.get("type") or raw.get("messageType")),
            "serverId": _as_str(
                media.get("serverId") or raw.get("serverId") or raw.get("msgId")
            ),
            "fileName": _as_str(media.get("fileName") or media.get("name")),
            "durationMs": media.get("durationMs"),
            "mimeType": _as_str(media.get("mimeType")),
            "byteLength": media.get("byteLength"),
        }

    msg_type = (_as_str(raw.get("messageType") or raw.get("type")) or "").lower()
    if msg_type in ("image", "voice", "video", "file"):
        return {
            "type": msg_type,
            "serverId": _as_str(raw.get("serverId") or raw.get("msgId")),
            "fileName": _as_str(raw.get("fileName")),
            "durationMs": raw.get("durationMs"),
            "mimeType": _as_str(raw.get("mimeType")),
            "byteLength": raw.get("byteLength"),
        }
    return None


def normalize_event(
    raw: dict[str, Any],
    *,
    device_id: str,
    account_id: str,
    self_id: str | None = None,
    self_names: Iterable[str] = (),
    group_require_mention: bool = True,
    deduplicator: EventDeduplicator | None = None,
) -> InboundEvent | None:
    """Normalize a raw ``SYNC_EVENTS`` entry into an ``InboundEvent``.

    Returns ``None`` when the event should be ignored (duplicate, self-echo,
    missing conversation identifier, or unmentioned group message when
    ``group_require_mention`` is enabled).
    """
    payload = raw.get("payload") if isinstance(raw.get("payload"), dict) else raw

    event_id = (
        _as_str(raw.get("eventId"))
        or _as_str(payload.get("eventId"))
        or _as_str(raw.get("id"))
        or _as_str(payload.get("id"))
    )
    server_id = (
        _as_str(payload.get("serverId"))
        or _as_str(raw.get("serverId"))
        or _as_str(payload.get("msgId"))
    )

    if deduplicator is not None and deduplicator.check_and_mark(event_id, server_id):
        return None

    direction = (_as_str(payload.get("direction") or raw.get("direction")) or "").upper()
    if (
        payload.get("fromSelf") is True
        or payload.get("isSelf") is True
        or raw.get("fromSelf") is True
        or direction == "OUTBOUND"
    ):
        return None

    conversation_id = (
        _as_str(payload.get("conversationId"))
        or _as_str(payload.get("chatId"))
        or _as_str(payload.get("roomId"))
        or _as_str(payload.get("peer"))
        or _as_str(payload.get("fromUser"))
        or _as_str(raw.get("conversationId"))
    )
    if not conversation_id:
        return None

    sender_id = (
        _as_str(payload.get("senderId"))
        or _as_str(payload.get("sender"))
        or _as_str(payload.get("fromUser"))
        or conversation_id
    )
    sender_name = _as_str(payload.get("senderName") or payload.get("displayName"))

    is_group = bool(payload.get("isGroup")) or is_group_conversation(conversation_id)
    text = str(
        payload.get("text")
        if payload.get("text") is not None
        else (payload.get("content") if payload.get("content") is not None else "")
    )

    mentions = extract_mentions(payload)
    mentioned_self = is_self_mentioned(
        payload,
        text,
        mentions,
        self_id=self_id,
        self_names=self_names,
    )

    if is_group and group_require_mention and not mentioned_self:
        return None

    ts_raw = payload.get("timestampMs") or payload.get("timestamp") or raw.get("timestamp")
    timestamp_ms: int | None = None
    if isinstance(ts_raw, (int, float)):
        timestamp_ms = int(ts_raw)

    return InboundEvent(
        event_id=event_id or server_id or "",
        server_id=server_id,
        conversation_id=conversation_id,
        sender_id=sender_id,
        sender_name=sender_name,
        is_group=is_group,
        text=text,
        mentions=mentions,
        mentioned_self=mentioned_self,
        quote=extract_quote(payload),
        media=extract_media(payload),
        timestamp_ms=timestamp_ms,
        raw=raw,
        account_id=account_id,
        device_id=device_id,
    )
