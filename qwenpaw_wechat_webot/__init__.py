"""Standalone third-party QwenPaw channel plugin for WeChat WebOT."""

from qwenpaw_wechat_webot.compat import (
    USING_NATIVE_QWENPAW_SDK,
    ChannelDeliveryError,
    ChannelDriver,
    DeliveryContext,
    InboundEvent,
    ManageRequest,
    ManageResponse,
    OutboundMessage,
)
from qwenpaw_wechat_webot.config import WebotConfig
from qwenpaw_wechat_webot.driver import WeChatWebotDriver
from qwenpaw_wechat_webot.normalize import EventDeduplicator, normalize_event
from qwenpaw_wechat_webot.stream_client import (
    FatalStreamError,
    RetryableStreamError,
    RpcResponse,
    SendResult,
    StreamError,
    StreamRpcError,
    TicketInfo,
    WebotStreamClient,
)

__version__ = "0.1.0"

__all__ = [
    "__version__",
    "USING_NATIVE_QWENPAW_SDK",
    "ChannelDeliveryError",
    "ChannelDriver",
    "DeliveryContext",
    "EventDeduplicator",
    "FatalStreamError",
    "InboundEvent",
    "ManageRequest",
    "ManageResponse",
    "OutboundMessage",
    "RetryableStreamError",
    "RpcResponse",
    "SendResult",
    "StreamError",
    "StreamRpcError",
    "TicketInfo",
    "WeChatWebotDriver",
    "WebotConfig",
    "WebotStreamClient",
    "normalize_event",
]
