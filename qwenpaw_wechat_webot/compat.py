"""Compatibility layer for QwenPaw channel worker SDK 1.2.0.

Imports native types from ``qwenpaw.plugins.channel_workers`` when running
inside a QwenPaw host, and falls back to clean typed equivalents for
standalone testing and development.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

USING_NATIVE_QWENPAW_SDK = False

try:
    from qwenpaw.plugins.channel_workers import (  # type: ignore[import-not-found]
        ChannelDeliveryError,
        ChannelDriver,
        DeliveryContext,
        InboundEvent,
        ManageRequest,
        ManageResponse,
        OutboundMessage,
    )

    USING_NATIVE_QWENPAW_SDK = True
except (ImportError, AttributeError):

    class ChannelDeliveryError(RuntimeError):
        """Raised when outbound channel delivery fails or ends ambiguously."""

        def __init__(
            self,
            message: str,
            *,
            side_effect_possible: bool = False,
            code: str | None = None,
            retryable: bool = False,
        ) -> None:
            super().__init__(message)
            self.side_effect_possible = side_effect_possible
            self.code = code
            self.retryable = retryable

    @dataclass
    class DeliveryContext:
        """Tracks durable delivery step preparation and progress."""

        delivery_id: str | None = None
        prepared_steps: list[dict[str, Any]] = field(default_factory=list)
        progress_records: list[dict[str, Any]] = field(default_factory=list)

        def prepare_step(
            self,
            step_name: str,
            *,
            idempotency_key: str | None = None,
            payload: dict[str, Any] | None = None,
        ) -> dict[str, Any]:
            record: dict[str, Any] = {
                "step": step_name,
                "idempotency_key": idempotency_key,
                "payload": payload or {},
            }
            self.prepared_steps.append(record)
            return record

        def record_progress(
            self,
            step_name: str,
            *,
            state: str,
            external_id: str | None = None,
            detail: dict[str, Any] | None = None,
        ) -> dict[str, Any]:
            record: dict[str, Any] = {
                "step": step_name,
                "state": state,
                "external_id": external_id,
                "detail": detail or {},
            }
            self.progress_records.append(record)
            return record

    @dataclass
    class OutboundMessage:
        """Represents a normalized outbound message passed to ``driver.send``."""

        target: str
        text: str | None = None
        mentions: list[str] = field(default_factory=list)
        media_type: str | None = None
        media_bytes: bytes | None = None
        file_name: str | None = None
        duration_ms: int | None = None
        thumbnail_bytes: bytes | None = None
        media_id: str | None = None
        operation_id: str | None = None
        reply_to: str | None = None
        metadata: dict[str, Any] = field(default_factory=dict)

    @dataclass
    class InboundEvent:
        """Represents a normalized inbound event emitted by the driver."""

        event_id: str
        server_id: str | None
        conversation_id: str
        sender_id: str
        sender_name: str | None
        is_group: bool
        text: str
        mentions: list[str] = field(default_factory=list)
        mentioned_self: bool = False
        quote: dict[str, Any] | None = None
        media: dict[str, Any] | None = None
        timestamp_ms: int | None = None
        raw: dict[str, Any] = field(default_factory=dict)
        account_id: str = ""
        device_id: str = ""

    @dataclass
    class ManageRequest:
        """Control-plane request handled by ``ChannelDriver.manage``."""

        action: str
        config: dict[str, Any] = field(default_factory=dict)
        params: dict[str, Any] = field(default_factory=dict)

    @dataclass
    class ManageResponse:
        """Control-plane response returned by ``ChannelDriver.manage``."""

        ok: bool
        action: str
        data: dict[str, Any] = field(default_factory=dict)
        error: str | None = None
        code: str | None = None
        status: int | None = None

    class ChannelDriver:
        """Minimal compatible base class for QwenPaw channel drivers."""

        async def start(self) -> None:  # pragma: no cover - abstract contract
            raise NotImplementedError

        async def stop(self) -> None:  # pragma: no cover - abstract contract
            raise NotImplementedError

        async def resolve_target(
            self, target: str
        ) -> str:  # pragma: no cover - abstract contract
            raise NotImplementedError

        async def send(
            self,
            message: OutboundMessage,
            context: DeliveryContext | None = None,
        ) -> dict[str, Any]:  # pragma: no cover - abstract contract
            raise NotImplementedError

        @staticmethod
        async def manage(
            request: ManageRequest,
        ) -> ManageResponse:  # pragma: no cover - abstract contract
            raise NotImplementedError


__all__ = [
    "USING_NATIVE_QWENPAW_SDK",
    "ChannelDeliveryError",
    "ChannelDriver",
    "DeliveryContext",
    "InboundEvent",
    "ManageRequest",
    "ManageResponse",
    "OutboundMessage",
]
