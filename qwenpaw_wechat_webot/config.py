"""Configuration parsing and validation for WeChat WebOT channel plugin."""

from __future__ import annotations

import re
import secrets
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import quote, urlparse

CONSUMER_ID_RE = re.compile(r"^[A-Za-z0-9_-]{16,64}$")
DEFAULT_BASE_URL = "https://api.wechatwe.bot"
CLIENT_NAME = "qwenpaw-wechat-webot"
CLIENT_VERSION = "0.1.0"
PROTOCOL_NAME = "webot.stream.v1"


def generate_consumer_id(prefix: str = "qwenpaw_") -> str:
    """Generate a consumerId matching ``^[A-Za-z0-9_-]{16,64}$``."""
    suffix = secrets.token_hex(12)  # 24 hex chars
    candidate = f"{prefix}{suffix}"[:64]
    if not CONSUMER_ID_RE.match(candidate):
        candidate = f"qwenpaw_{suffix}"
    return candidate


@dataclass(frozen=True)
class WebotConfig:
    """Validated runtime configuration for a WeChat WebOT stream connection."""

    base_url: str
    api_key: str
    device_id: str
    account_id: str
    consumer_id: str = field(default_factory=generate_consumer_id)
    group_require_mention: bool = True
    subscriptions: tuple[str, ...] = ("MESSAGE",)
    poll_interval_ms: int = 500
    poll_max_attempts: int = 20
    reconnect_base_delay_ms: int = 500
    reconnect_max_delay_ms: int = 30_000
    request_timeout_s: float = 30.0
    connect_timeout_s: float = 15.0
    chunk_size_bytes: int = 256 * 1024

    def __post_init__(self) -> None:
        normalized_url = self.base_url.strip().rstrip("/")
        parsed = urlparse(normalized_url)
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            raise ValueError(
                f"base_url must be a valid http(s) URL, got: {self.base_url!r}"
            )
        object.__setattr__(self, "base_url", normalized_url)

        if not self.api_key or not self.api_key.strip():
            raise ValueError("api_key must be a non-empty string")
        object.__setattr__(self, "api_key", self.api_key.strip())

        if not self.device_id or not self.device_id.strip():
            raise ValueError("device_id must be a non-empty string")
        object.__setattr__(self, "device_id", self.device_id.strip())

        if not self.account_id or not self.account_id.strip():
            raise ValueError("account_id must be a non-empty string")
        object.__setattr__(self, "account_id", self.account_id.strip())

        if not CONSUMER_ID_RE.match(self.consumer_id):
            raise ValueError(
                "consumer_id must be 16..64 chars matching ^[A-Za-z0-9_-]{16,64}$"
            )

        subs = tuple(dict.fromkeys(str(s).strip() for s in self.subscriptions if s))
        if not subs:
            raise ValueError("subscriptions must contain at least one entry")
        object.__setattr__(self, "subscriptions", subs)

        if self.poll_interval_ms < 0:
            raise ValueError("poll_interval_ms must be >= 0")
        if self.poll_max_attempts < 1:
            raise ValueError("poll_max_attempts must be >= 1")
        if self.chunk_size_bytes < 1:
            raise ValueError("chunk_size_bytes must be >= 1")

    def ticket_exchange_url(self) -> str:
        """Build the Step 1 HTTP POST URL for one-time ticket exchange."""
        encoded_device = quote(self.device_id, safe="")
        encoded_account = quote(self.account_id, safe="")
        return (
            f"{self.base_url}/stream/v1/devices/{encoded_device}"
            f"/accounts/{encoded_account}/connections/open"
        )

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> WebotConfig:
        """Create a validated ``WebotConfig`` from a plugin configuration dict."""
        consumer_raw = data.get("consumer_id")
        consumer_id = (
            str(consumer_raw).strip()
            if consumer_raw is not None and str(consumer_raw).strip()
            else generate_consumer_id()
        )
        raw_subs = data.get("subscriptions", ("MESSAGE",))
        if isinstance(raw_subs, str):
            subscriptions: tuple[str, ...] = (raw_subs,)
        else:
            subscriptions = tuple(raw_subs)

        return cls(
            base_url=str(data.get("base_url") or DEFAULT_BASE_URL),
            api_key=str(data.get("api_key") or ""),
            device_id=str(data.get("device_id") or ""),
            account_id=str(data.get("account_id") or ""),
            consumer_id=consumer_id,
            group_require_mention=bool(data.get("group_require_mention", True)),
            subscriptions=subscriptions,
            poll_interval_ms=int(data.get("poll_interval_ms", 500)),
            poll_max_attempts=int(data.get("poll_max_attempts", 20)),
            reconnect_base_delay_ms=int(data.get("reconnect_base_delay_ms", 500)),
            reconnect_max_delay_ms=int(data.get("reconnect_max_delay_ms", 30_000)),
            request_timeout_s=float(data.get("request_timeout_s", 30.0)),
            connect_timeout_s=float(data.get("connect_timeout_s", 15.0)),
            chunk_size_bytes=int(data.get("chunk_size_bytes", 256 * 1024)),
        )
