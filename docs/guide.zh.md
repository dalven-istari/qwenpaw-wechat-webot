# QwenPaw 微信（WebOT）渠道插件指南

[English](./guide.md) | 简体中文 · [返回 README](../README.zh.md)

本指南介绍如何配置、运行与排查适用于 QwenPaw SDK 1.2.0 的独立第三方插件 `qwenpaw-wechat-webot`。

- 产品官网：https://wechatwe.bot
- 公开 API 与接入文档：https://docs.wechatwe.bot

---

## 1. 连接模式

### 云端模式

使用公开的 WeChat WebOT API 网关：

- `base_url`：`https://api.wechatwe.bot`
- 凭据：来自 WebOT 工作区的 `api_key`、`device_id` 与 `account_id`。

### 本地模式

直接指向本地 WeChat WebOT OpenAPI 端点：

- `base_url`：`http://127.0.0.1:28781`
- 凭据：本地环境的 `api_key`、`device_id` 与 `account_id`。

---

## 2. 配置说明（`channel.json`）

| 字段 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `base_url` | string (URI) | 是 | `https://api.wechatwe.bot` | WebOT API 基础地址（云端或本地）。 |
| `api_key` | string | 是 | — | 第一步换取 ticket 时使用的 Bearer API Key。 |
| `device_id` | string | 是 | — | 托管该微信账号的公开 `deviceId`。 |
| `account_id` | string | 是 | — | 目标微信账号的公开 `accountId`。 |
| `consumer_id` | string | 否 | 自动生成 | 匹配 `^[A-Za-z0-9_-]{16,64}$`，唯一标识当前流消费者。 |
| `group_require_mention` | boolean | 否 | `true` | 仅当 `@chatroom` 消息显式 `@mention` 当前账号时才发出事件。 |
| `subscriptions` | string[] | 否 | `["MESSAGE"]` | 换取 ticket 时请求的事件流订阅列表。 |
| `poll_interval_ms` | integer | 否 | `500` | 调用 `read*OperationOnDevice` 轮询之间的间隔（毫秒）。 |
| `poll_max_attempts` | integer | 否 | `20` | 抛出 `ChannelDeliveryError(side_effect_possible=True)` 前的最大轮询次数。 |

独占资源锁：`["base_url", "device_id", "account_id"]`。同一组 `(base_url, device_id, account_id, consumer_id)` 同时只应由一个活跃消费者持有流连接。

---

## 3. 协议生命周期（`webot.stream.v1`）

1. **换取 Ticket（HTTP POST）**
   - 接口：`POST {baseUrl}/stream/v1/devices/{deviceId}/accounts/{urlEncodedAccountId}/connections/open`
   - 请求头：`Authorization: Bearer {apiKey}`、`Content-Type: application/json`
   - 请求体：
     ```json
     {
       "consumerId": "qwenpaw_...",
       "subscriptions": ["MESSAGE"],
       "clientMeta": {
         "name": "qwenpaw-wechat-webot",
         "version": "0.1.0"
       }
     }
     ```
2. **WebSocket 升级**
   - 使用子协议 `webot.stream.v1` 与请求头 `X-Webot-Stream-Ticket: {ticket}` 连接到返回的 `endpoint`。
   - 等待 `hello` 帧，读取 `connectionId`、`cursor`、`headCursor` 与 `heartbeatSeconds`。
3. **事件与确认**
   - 收到 `event` 帧后，先完成标准化并交给驱动回调处理，**然后**再发送 `ack`。
   - `ack` 帧严格限定为 `{ version, type, connectionId, deliveryId, cursor }`，不包含多余字段。
   - 服务端返回 `acked` 表示确认收到。
4. **心跳与重连**
   - 客户端对服务端 `ping` 回复 `pong`，并按 `heartbeatSeconds` 周期性发送 `ping` 帧。
   - 遇到网络断开或 `retryable: true` 的 `close`/`error` 帧时，客户端执行退避（优先使用服务端返回的 `retryAfterMs`，否则使用带抖动的指数退避），并通过第一步重新申请**新的** ticket。
   - 遇到 `retryable: false`（例如 `401`、`403`、`409 StreamConsumerOccupied`）时，立即停止重连并抛出 `FatalStreamError`。

---

## 4. 私聊与群聊标准化规则

- **私聊（DM）**：不以 `@chatroom` 结尾的会话直接输出（排除自身回显消息）。
- **群聊（`@chatroom`）**：
  - 当 `group_require_mention` 为 `true` 时，仅在当前账号被显式提及时输出（通过 `mentionedSelf`、`isAtMe`、`atAll`、包含当前账号 `wxid` 或 `notify@all` 的 `mentions`/`atUserList`，或文本中的 `@nickname` / `@wxid` 判定）。
- **引用消息**：引用/回复上下文（`quote`、`quotedMessage`、`referMsg`、`replyTo`）统一标准化为 `{ serverId, senderId, text, type }`。
- **去重**：基于 `eventId` 与 `serverId` 的有界 FIFO 缓存，防止重连重放导致重复投递。

---

## 5. 媒体处理流程

### 出站发送

- **文本**：`sendTextOnceOnDevice` → 轮询 `readTextOperationOnDevice`
- **图片**：`uploadImageAssetOnDevice` → `sendImageOnDevice` → 轮询 `readImageOperationOnDevice`
- **语音**：`uploadVoiceAssetOnDevice` → `sendVoiceOnDevice` → 轮询 `readVoiceOperationOnDevice`
- **视频**：`beginVideoAssetOnDevice` → `appendVideoAssetChunkOnDevice`（先 `VIDEO` 后 `THUMBNAIL`，并携带 `revision`）→ `completeVideoAssetOnDevice` → `sendVideoOnDevice` → 轮询 `readVideoOperationOnDevice`
- **文件**：`beginFileAssetOnDevice` → `appendFileAssetChunkOnDevice`（携带 `revision`）→ `completeFileAssetOnDevice` → `sendFileOnDevice` → 轮询 `readFileOperationOnDevice`

所有分片上传在调用 `begin*` 之前均会计算小写十六进制 SHA-256 校验和。

### 入站下载

调用 `driver.download_media(media_type, server_id)` 获取媒体字节，对应接口如下：

- `downloadChatImageFileOnDevice`
- `downloadChatVoiceFileOnDevice`
- `downloadChatVideoFileOnDevice`
- `downloadChatFileFileOnDevice`

---

## 6. 连通性验证

```python
from qwenpaw_wechat_webot import ManageRequest, WeChatWebotDriver

response = await WeChatWebotDriver.manage(
    ManageRequest(
        action="connection.verify",
        config={
            "base_url": "https://api.wechatwe.bot",
            "api_key": "YOUR_API_KEY",
            "device_id": "YOUR_DEVICE_ID",
            "account_id": "YOUR_ACCOUNT_ID",
        },
    )
)
assert response.ok
print(response.data["profile"])
```

`connection.verify` 会执行一次性的 ticket 交换，通过 `webot.stream.v1` 建立连接，调用 `readWechatSelfProfileOnDevice`，随后正常关闭连接而不会进入重连循环。

---

## 7. 故障排查

| 现象 / 状态码 | 含义 | 处理方式 |
| --- | --- | --- |
| `401 Unauthorized` | `api_key` 无效、已吊销或缺失。 | 在 WebOT 设置中核对 Bearer `api_key`（参见 https://docs.wechatwe.bot）。插件会自动停止重连。 |
| `403 Forbidden` | 当前密钥没有指定 `device_id` 或 `account_id` 的访问权限。 | 确认密钥权限范围及 `device_id`/`account_id` 配对关系。插件会自动停止重连。 |
| `409 StreamConsumerOccupied` | 另一个活跃的 WebSocket 已占用相同的 `consumer_id`。 | 停止重复运行的进程，或配置不同的 `consumer_id`（`^[A-Za-z0-9_-]{16,64}$`）。插件会自动停止重连。 |
| `ChannelDeliveryError(side_effect_possible=True)`（`UNKNOWN` / `MAY_HAVE_SENT`） | 达到 `poll_max_attempts` 后发送结果仍不明确。 | **切勿使用新的 `operationId` 自动重试**，因为消息可能已经发出。请使用相同的 `operationId` 查询 `read*OperationOnDevice`，或确认投递状态后再决定是否重发。 |
| 携带 `retryable: true` 的反复重连 | 临时网络波动或上游服务重启。 | 客户端会自动退避（优先 `retryAfterMs`，否则使用带抖动的指数退避），并在每次重连时重新获取新 ticket。请检查到 `base_url` 的网络连通性。 |
