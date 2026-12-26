# QwenPaw WeChat (WebOT) Channel Plugin Guide

English | [简体中文](./guide.zh.md) · [Back to README](../README.md)

This guide explains how to configure, operate, and troubleshoot the independent third-party `qwenpaw-wechat-webot` plugin for QwenPaw SDK 1.2.0.

- Product website: https://wechatwe.bot
- Public API & onboarding documentation: https://docs.wechatwe.bot

---

## 1. Connection Modes

### Cloud Mode

Use the public WeChat WebOT API gateway:

- `base_url`: `https://api.wechatwe.bot`
- Credentials: `api_key`, `device_id`, and `account_id` from your WebOT workspace.

### Local Mode

Point directly at a local WeChat WebOT OpenAPI endpoint:

- `base_url`: `http://127.0.0.1:28781`
- Credentials: your local `api_key`, `device_id`, and `account_id`.

---

## 2. Configuration Reference (`channel.json`)

| Field | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `base_url` | string (URI) | Yes | `https://api.wechatwe.bot` | WebOT API base URL (Cloud or Local). |
| `api_key` | string | Yes | — | Bearer API key used in Step 1 ticket exchange. |
| `device_id` | string | Yes | — | Public `deviceId` hosting the WeChat account. |
| `account_id` | string | Yes | — | Public `accountId` of the target WeChat account. |
| `consumer_id` | string | No | auto-generated | Matches `^[A-Za-z0-9_-]{16,64}$`. Uniquely identifies this stream consumer. |
| `group_require_mention` | boolean | No | `true` | Only emit `@chatroom` messages that `@mention` the connected account. |
| `subscriptions` | string[] | No | `["MESSAGE"]` | Event stream subscriptions requested during ticket exchange. |
| `poll_interval_ms` | integer | No | `500` | Delay between `read*OperationOnDevice` polls. |
| `poll_max_attempts` | integer | No | `20` | Maximum poll attempts before raising `ChannelDeliveryError(side_effect_possible=True)`. |

Exclusive resource lock: `["base_url", "device_id", "account_id"]`. Only one active consumer should hold a stream connection for the same `(base_url, device_id, account_id, consumer_id)` tuple.

---

## 3. Protocol Lifecycle (`webot.stream.v1`)

1. **Ticket Exchange (HTTP POST)**
   - Endpoint: `POST {baseUrl}/stream/v1/devices/{deviceId}/accounts/{urlEncodedAccountId}/connections/open`
   - Headers: `Authorization: Bearer {apiKey}`, `Content-Type: application/json`
   - Body:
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
2. **WebSocket Upgrade**
   - Connects to the returned `endpoint` with subprotocol `webot.stream.v1` and header `X-Webot-Stream-Ticket: {ticket}`.
   - Awaits the `hello` frame to capture `connectionId`, `cursor`, `headCursor`, and `heartbeatSeconds`.
3. **Events & Acknowledgements**
   - Incoming `event` frames are normalized and passed to the driver callback **before** sending `ack`.
   - `ack` frames are strictly scoped to `{ version, type, connectionId, deliveryId, cursor }` with no extra fields.
   - Server confirms receipt with `acked`.
4. **Heartbeats & Reconnection**
   - Client responds to server `ping` with `pong` and emits periodic `ping` frames every `heartbeatSeconds`.
   - On network drop or `close`/`error` with `retryable: true`, the client backs off (`retryAfterMs` when provided, otherwise exponential jitter) and requests a **fresh** ticket via Step 1.
   - On `retryable: false` (e.g. `401`, `403`, `409 StreamConsumerOccupied`), reconnection stops immediately and a `FatalStreamError` is surfaced.

---

## 4. DM & Group Normalization Rules

- **Direct messages (DM)**: Conversations not ending in `@chatroom` are emitted directly (excluding self-echoes).
- **Group chats (`@chatroom`)**:
  - When `group_require_mention` is `true`, messages are emitted only when the account is explicitly mentioned (via `mentionedSelf`, `isAtMe`, `atAll`, `mentions`/`atUserList` containing the account's `wxid` or `notify@all`, or `@nickname` / `@wxid` in text).
- **Quotes**: Quoted/replied context (`quote`, `quotedMessage`, `referMsg`, `replyTo`) is normalized to `{ serverId, senderId, text, type }`.
- **Deduplication**: Bounded FIFO cache keyed by `eventId` and `serverId` prevents duplicate deliveries across reconnect replays.

---

## 5. Media Workflows

### Outbound

- **Text**: `sendTextOnceOnDevice` → poll `readTextOperationOnDevice`
- **Image**: `uploadImageAssetOnDevice` → `sendImageOnDevice` → poll `readImageOperationOnDevice`
- **Voice**: `uploadVoiceAssetOnDevice` → `sendVoiceOnDevice` → poll `readVoiceOperationOnDevice`
- **Video**: `beginVideoAssetOnDevice` → `appendVideoAssetChunkOnDevice` (`VIDEO`, then `THUMBNAIL`, carrying `revision`) → `completeVideoAssetOnDevice` → `sendVideoOnDevice` → poll `readVideoOperationOnDevice`
- **File**: `beginFileAssetOnDevice` → `appendFileAssetChunkOnDevice` (carrying `revision`) → `completeFileAssetOnDevice` → `sendFileOnDevice` → poll `readFileOperationOnDevice`

All chunked uploads compute lowercase hex SHA-256 checksums before calling `begin*`.

### Inbound

Use `driver.download_media(media_type, server_id)` to fetch media bytes via:

- `downloadChatImageFileOnDevice`
- `downloadChatVoiceFileOnDevice`
- `downloadChatVideoFileOnDevice`
- `downloadChatFileFileOnDevice`

---

## 6. Connection Verification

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

`connection.verify` executes a one-shot ticket exchange, connects over `webot.stream.v1`, calls `readWechatSelfProfileOnDevice`, and closes cleanly without entering a reconnect loop.

---

## 7. Troubleshooting

| Symptom / Code | Meaning | Action |
| --- | --- | --- |
| `401 Unauthorized` | Invalid, revoked, or missing `api_key`. | Verify the Bearer `api_key` in your WebOT settings (see https://docs.wechatwe.bot). Reconnect stops automatically. |
| `403 Forbidden` | Key lacks permission for the specified `device_id` or `account_id`. | Confirm key scope and `device_id`/`account_id` pairing. Reconnect stops automatically. |
| `409 StreamConsumerOccupied` | Another active WebSocket already holds the same `consumer_id`. | Stop the duplicate runner process or configure a distinct `consumer_id` (`^[A-Za-z0-9_-]{16,64}$`). Reconnect stops automatically. |
| `ChannelDeliveryError(side_effect_possible=True)` (`UNKNOWN` / `MAY_HAVE_SENT`) | The send operation remained ambiguous after exhausting `poll_max_attempts`. | **Do NOT automatically retry with a new `operationId`**, as the message may already have been sent. Query `read*OperationOnDevice` with the same `operationId` or confirm delivery before re-sending. |
| Repeated reconnects with `retryable: true` | Transient network or upstream restart. | Client automatically backs off (`retryAfterMs` or exponential jitter) and obtains a fresh ticket each attempt. Check network reachability to `base_url`. |
