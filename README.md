# qwenpaw-wechat-webot

Standalone third-party **QwenPaw** channel plugin (SDK 1.2.0) connecting WeChat accounts via the public [WeChat WebOT](https://wechatwe.bot) `webot.stream.v1` streaming and RPC protocol.

> Official product portal: https://wechatwe.bot  
> Public documentation: https://docs.wechatwe.bot  
> Plugin guide: [docs/guide.md](docs/guide.md)

*Disclaimer: This is an independent third-party open-source plugin maintained by Dalven Istari.*

## Features

- Two-step `webot.stream.v1` connection (`POST /stream/v1/devices/{deviceId}/accounts/{accountId}/connections/open` ticket exchange → WebSocket upgrade with `Sec-WebSocket-Protocol: webot.stream.v1` and `X-Webot-Stream-Ticket`).
- Automatic `ping`/`pong` heartbeats and strict `event` → durable handoff → `ack` → `acked` acknowledgement flow.
- Reconnect with backoff and fresh ticket exchange on transient drops or `retryable: true` close/error frames.
- Immediate fatal stop on non-retryable errors (`401`, `403`, `409 StreamConsumerOccupied`).
- Direct messages (DM) and `@chatroom` group normalization, `@mention` gating, quote extraction, and `eventId`/`serverId` deduplication.
- Full outbound RPC support for text, image, voice, chunked video, and chunked file delivery with safe `UNKNOWN` / `MAY_HAVE_SENT` polling using the **same** `operationId`.
- Inbound media download (`image`, `voice`, `video`, `file`) and directory query helpers (`conversations`, `contacts`, `chat rooms`, `chat room members`).
- Control-plane verification via `WeChatWebotDriver.manage(ManageRequest(action="connection.verify", config=...))`.

## Requirements

- Python `>= 3.11`
- WeChat WebOT Cloud (`https://api.wechatwe.bot`) or Local (`http://127.0.0.1:28781`) endpoint
- Public `deviceId`, `accountId`, and Bearer `apiKey`

## Quick Start

```bash
uv venv
uv pip install -e ".[dev]"
uv run pytest -v
```

### Minimal Configuration

```json
{
  "base_url": "https://api.wechatwe.bot",
  "api_key": "YOUR_API_KEY",
  "device_id": "YOUR_DEVICE_ID",
  "account_id": "YOUR_ACCOUNT_ID",
  "group_require_mention": true,
  "subscriptions": ["MESSAGE"],
  "poll_interval_ms": 500,
  "poll_max_attempts": 20
}
```

For local mode, set `base_url` to `http://127.0.0.1:28781`.

---

## 中文说明

`qwenpaw-wechat-webot` 是由 Dalven Istari 维护的独立第三方 **QwenPaw** 微信渠道插件（适配 SDK 1.2.0），通过 [WeChat WebOT](https://wechatwe.bot) 公开的 `webot.stream.v1` 协议收发消息与媒体。

> 官网：https://wechatwe.bot  
> 公开文档：https://docs.wechatwe.bot  
> 完整使用指南：[docs/guide.md](docs/guide.md)

### 核心特性

- 标准两步式 `webot.stream.v1` 建链：HTTP POST 换取一次性 ticket，随后携带 `Sec-WebSocket-Protocol: webot.stream.v1` 与 `X-Webot-Stream-Ticket` 升级 WebSocket。
- 自动 `ping`/`pong` 心跳，严格遵循“先完成持久交接、再发送 `ack`、接收 `acked` 确认”的事件确认流程。
- 遇到网络断开或 `retryable: true` 的 `close`/`error` 帧时自动退避并重新申请新 ticket 重连；遇到 `401`、`403`、`409 StreamConsumerOccupied` 等不可重试错误时立即停止并上报致命错误。
- 支持私聊（DM）与 `@chatroom` 群聊消息标准化、`@mention` 门控、引用上下文解析与基于 `eventId`/`serverId` 的去重。
- 支持文本、图片、语音、分片视频、分片文件发送与入站媒体下载；当发送处于 `QUEUED`、`MAY_HAVE_SENT` 或 `UNKNOWN` 状态时，始终使用同一个 `operationId` 轮询，绝不重复生成新 `operationId`。
- 支持 `connection.verify` 管理动作（通过 `readWechatSelfProfileOnDevice` 验证连通性与账号信息）。

### 本地安装与测试

```bash
uv venv
uv pip install -e ".[dev]"
uv run pytest -v
```

### License

MIT License — Copyright (c) 2026 Dalven Istari.
