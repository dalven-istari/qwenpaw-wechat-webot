# qwenpaw-wechat-webot

English | [简体中文](./README.zh.md)

Standalone third-party **QwenPaw** channel plugin (SDK 1.2.0) connecting WeChat accounts via the public [WeChat WebOT](https://wechatwe.bot) `webot.stream.v1` streaming and RPC protocol.

> Official product portal: https://wechatwe.bot  
> Public documentation: https://docs.wechatwe.bot  
> Plugin guide: [docs/guide.md](./docs/guide.md)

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

## License

MIT License — Copyright (c) 2026 Dalven Istari.
