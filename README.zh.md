# qwenpaw-wechat-webot

[English](./README.md) | 简体中文

独立第三方 **QwenPaw** 渠道插件（适配 SDK 1.2.0），通过 [WeChat WebOT](https://wechatwe.bot) 公开的 `webot.stream.v1` 流式与 RPC 协议接入微信账号。

> 官方产品门户：https://wechatwe.bot  
> 公开文档：https://docs.wechatwe.bot  
> 插件使用指南：[docs/guide.zh.md](./docs/guide.zh.md)

*免责声明：本仓库是由 Dalven Istari 维护的独立第三方开源插件。*

## 核心特性

- 标准两步式 `webot.stream.v1` 建链（`POST /stream/v1/devices/{deviceId}/accounts/{accountId}/connections/open` 换取一次性 ticket → 携带 `Sec-WebSocket-Protocol: webot.stream.v1` 与 `X-Webot-Stream-Ticket` 升级 WebSocket）。
- 自动 `ping`/`pong` 心跳，严格遵循 `event` → 持久交接 → `ack` → `acked` 的确认流程。
- 遇到网络断开或 `retryable: true` 的 `close`/`error` 帧时自动退避并重新申请新 ticket 重连。
- 遇到不可重试错误（`401`、`403`、`409 StreamConsumerOccupied`）时立即停止并上报致命错误。
- 支持私聊（DM）与 `@chatroom` 群聊消息标准化、`@mention` 门控、引用上下文提取以及基于 `eventId`/`serverId` 的去重。
- 完整出站 RPC 支持文本、图片、语音、分片视频与分片文件发送；处于 `UNKNOWN` / `MAY_HAVE_SENT` 状态时，始终使用**同一个** `operationId` 安全轮询。
- 支持入站媒体下载（`image`、`voice`、`video`、`file`）与目录查询辅助方法（`conversations`、`contacts`、`chat rooms`、`chat room members`）。
- 支持通过 `WeChatWebotDriver.manage(ManageRequest(action="connection.verify", config=...))` 执行控制面连通性验证。

## 环境要求

- Python `>= 3.11`
- WeChat WebOT 云端接口（`https://api.wechatwe.bot`）或本地接口（`http://127.0.0.1:28781`）
- 公开的 `deviceId`、`accountId` 与 Bearer `apiKey`

## 快速开始

```bash
uv venv
uv pip install -e ".[dev]"
uv run pytest -v
```

### 最小配置示例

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

使用本地模式时，请将 `base_url` 设为 `http://127.0.0.1:28781`。

## 许可证

MIT License — Copyright (c) 2026 Dalven Istari.
