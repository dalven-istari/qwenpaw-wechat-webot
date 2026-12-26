"""Real local HTTP + WebSocket mock server implementing ``webot.stream.v1``."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import unquote

import websockets

PROTOCOL = "webot.stream.v1"

ALLOWED_ACK_KEYS = frozenset({"version", "type", "connectionId", "deliveryId", "cursor"})
ALLOWED_PING_PONG_KEYS = frozenset({"version", "type", "connectionId", "timestamp"})
ALLOWED_REQUEST_KEYS = frozenset(
    {"version", "type", "requestId", "operationId", "path", "query", "headers", "body"}
)
ALLOWED_REQUEST_HEADER_KEYS = frozenset({"contentType", "ifMatch"})


def _get_header(ws: Any, name: str) -> str | None:
    # websockets >= 14 exposes ws.request.headers; v12-13 exposes ws.request_headers
    request = getattr(ws, "request", None)
    headers = getattr(request, "headers", None) if request is not None else None
    if headers is None:
        headers = getattr(ws, "request_headers", None)
    if headers is None:
        return None
    for k, v in headers.items():
        if k.lower() == name.lower():
            return v
    return None


@dataclass
class MockStreamServer:
    """In-process HTTP ticket-exchange + WebSocket ``webot.stream.v1`` server."""

    expected_api_key: str = "test-api-key"
    expected_device_id: str = "dev-001"
    expected_account_id: str = "acct-001"
    heartbeat_seconds: int = 20

    http_host: str = "127.0.0.1"
    http_port: int = 0
    ws_port: int = 0

    ticket_requests: list[dict[str, Any]] = field(default_factory=list)
    issued_tickets: dict[str, dict[str, Any]] = field(default_factory=dict)
    consumed_tickets: list[str] = field(default_factory=list)
    ws_connections: list[dict[str, Any]] = field(default_factory=list)
    received_frames: list[dict[str, Any]] = field(default_factory=list)
    frame_violations: list[str] = field(default_factory=list)
    rpc_calls: list[dict[str, Any]] = field(default_factory=list)
    acks_received: list[dict[str, Any]] = field(default_factory=list)
    pongs_received: list[dict[str, Any]] = field(default_factory=list)

    # Dynamic controls for tests
    ticket_error_response: tuple[int, dict[str, Any]] | None = None
    ticket_error_once: bool = False
    self_profile: dict[str, Any] = field(
        default_factory=lambda: {
            "wxid": "wxid_bot_self",
            "nickname": "WebOTBot",
            "alias": "webot_helper",
        }
    )
    conversations: list[dict[str, Any]] = field(
        default_factory=lambda: [
            {
                "conversationId": "wxid_alice",
                "nickname": "Alice",
                "remark": "Alice Work",
            },
            {
                "conversationId": "123456@chatroom",
                "name": "Engineering Team",
            },
        ]
    )
    contacts: list[dict[str, Any]] = field(
        default_factory=lambda: [
            {"wxid": "wxid_bob", "nickname": "Bob", "remark": "Bob Smith"},
        ]
    )
    chat_rooms: list[dict[str, Any]] = field(
        default_factory=lambda: [
            {"groupId": "999888@chatroom", "name": "Ops Room"},
        ]
    )
    chat_room_members: dict[str, list[dict[str, Any]]] = field(
        default_factory=lambda: {
            "123456@chatroom": [
                {"wxid": "wxid_alice", "nickname": "Alice"},
                {"wxid": "wxid_bot_self", "nickname": "WebOTBot"},
            ]
        }
    )
    download_assets: dict[str, bytes] = field(
        default_factory=lambda: {
            "srv_img_1": b"\x89PNGfakeimage",
            "srv_voc_1": b"SILKfakevoice",
            "srv_vid_1": b"MP4fakevideo",
            "srv_fil_1": b"PDFfakefile",
        }
    )

    # Send-operation state scripting: op_id -> list of states returned sequentially
    op_state_sequences: dict[str, list[str]] = field(default_factory=dict)
    default_send_sequence: list[str] = field(default_factory=lambda: ["QUEUED", "SENT"])
    _op_states_index: dict[str, int] = field(default_factory=dict)
    send_op_submissions: list[str] = field(default_factory=list)
    read_op_polls: list[tuple[str, str]] = field(default_factory=list)

    # Stored uploaded media assets
    uploaded_images: dict[str, bytes] = field(default_factory=dict)
    uploaded_voices: dict[str, tuple[bytes, int]] = field(default_factory=dict)
    video_assets: dict[str, dict[str, Any]] = field(default_factory=dict)
    file_assets: dict[str, dict[str, Any]] = field(default_factory=dict)

    # Optional hook invoked on RPC before default handler
    rpc_override: Callable[[dict[str, Any]], dict[str, Any] | None] | None = None

    _http_server: asyncio.AbstractServer | None = None
    _ws_server: Any = None
    _active_ws: Any = None
    _active_connection_id: str | None = None
    _cursor: int = 0
    _connected_event: asyncio.Event = field(default_factory=asyncio.Event)

    @property
    def base_url(self) -> str:
        return f"http://{self.http_host}:{self.http_port}"

    @property
    def ws_endpoint(self) -> str:
        return f"ws://{self.http_host}:{self.ws_port}/stream/v1/connect"

    async def start(self) -> None:
        self._http_server = await asyncio.start_server(
            self._handle_http, self.http_host, 0
        )
        http_sock = self._http_server.sockets[0]
        self.http_port = http_sock.getsockname()[1]

        self._ws_server = await websockets.serve(
            self._handle_ws,
            self.http_host,
            0,
            subprotocols=[PROTOCOL],
            ping_interval=None,
        )
        ws_sock = self._ws_server.sockets[0]
        self.ws_port = ws_sock.getsockname()[1]

    async def stop(self) -> None:
        if self._active_ws is not None:
            try:
                await self._active_ws.close()
            except Exception:
                pass
            self._active_ws = None
        if self._ws_server is not None:
            self._ws_server.close()
            await self._ws_server.wait_closed()
            self._ws_server = None
        if self._http_server is not None:
            self._http_server.close()
            await self._http_server.wait_closed()
            self._http_server = None

    async def wait_for_ws(self, timeout: float = 5.0) -> None:
        await asyncio.wait_for(self._connected_event.wait(), timeout=timeout)

    async def push_frame(self, frame: dict[str, Any]) -> None:
        ws = self._active_ws
        if ws is None:
            raise RuntimeError("No active WebSocket connection")
        await ws.send(json.dumps(frame))

    async def push_event_delivery(
        self, events: list[dict[str, Any]], *, delivery_id: str | None = None
    ) -> tuple[str, int]:
        self._cursor += 1
        del_id = delivery_id or f"del_{uuid.uuid4().hex[:12]}"
        frame = {
            "version": 1,
            "type": "event",
            "connectionId": self._active_connection_id or "",
            "deliveryId": del_id,
            "cursor": self._cursor,
            "streamKind": "SYNC_EVENTS",
            "events": events,
        }
        await self.push_frame(frame)
        return del_id, self._cursor

    async def push_ping(self, timestamp: int = 1234567890) -> None:
        await self.push_frame(
            {
                "version": 1,
                "type": "ping",
                "connectionId": self._active_connection_id or "",
                "timestamp": timestamp,
            }
        )

    async def push_close(
        self,
        *,
        code: int | str = 1012,
        reason: str = "Service restart",
        retryable: bool = True,
        retry_after_ms: int | None = 50,
    ) -> None:
        frame: dict[str, Any] = {
            "version": 1,
            "type": "close",
            "code": code,
            "reason": reason,
            "retryable": retryable,
        }
        if retry_after_ms is not None:
            frame["retryAfterMs"] = retry_after_ms
        await self.push_frame(frame)

    # ------------------------------------------------------------------
    # HTTP Step 1 Ticket Exchange Server
    # ------------------------------------------------------------------

    async def _handle_http(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            raw_head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=5.0)
        except Exception:
            writer.close()
            return

        head_text = raw_head.decode("latin-1")
        lines = head_text.split("\r\n")
        request_line = lines[0].split(" ")
        method, path = request_line[0], request_line[1]

        headers: dict[str, str] = {}
        for line in lines[1:]:
            if ":" in line:
                k, v = line.split(":", 1)
                headers[k.strip().lower()] = v.strip()

        content_length = int(headers.get("content-length", "0"))
        body_bytes = (
            await asyncio.wait_for(reader.readexactly(content_length), timeout=5.0)
            if content_length > 0
            else b""
        )
        body_json = json.loads(body_bytes.decode("utf-8")) if body_bytes else {}

        self.ticket_requests.append(
            {
                "method": method,
                "path": path,
                "headers": headers,
                "body": body_json,
            }
        )

        # Validate route
        parts = path.strip("/").split("/")
        if (
            method != "POST"
            or len(parts) != 8
            or parts[0:3] != ["stream", "v1", "devices"]
            or parts[4] != "accounts"
            or parts[6:8] != ["connections", "open"]
        ):
            await self._send_http_json(writer, 404, {"code": "NotFound", "title": "Not Found"})
            return

        device_id = unquote(parts[3])
        account_id = unquote(parts[5])

        if self.ticket_error_response is not None:
            status, payload = self.ticket_error_response
            if self.ticket_error_once:
                self.ticket_error_response = None
                self.ticket_error_once = False
            await self._send_http_json(writer, status, payload)
            return

        auth = headers.get("authorization", "")
        if auth != f"Bearer {self.expected_api_key}":
            await self._send_http_json(
                writer, 401, {"code": "Unauthorized", "title": "Invalid API key"}
            )
            return

        if device_id != self.expected_device_id or account_id != self.expected_account_id:
            await self._send_http_json(
                writer, 403, {"code": "Forbidden", "title": "Account scope denied"}
            )
            return

        ticket = f"tkt_{uuid.uuid4().hex}"
        ticket_id = str(uuid.uuid4())
        self.issued_tickets[ticket] = {
            "ticketId": ticket_id,
            "deviceId": device_id,
            "accountId": account_id,
            "consumerId": body_json.get("consumerId"),
            "subscriptions": body_json.get("subscriptions", []),
            "clientMeta": body_json.get("clientMeta", {}),
        }

        await self._send_http_json(
            writer,
            200,
            {
                "endpoint": self.ws_endpoint,
                "ticket": ticket,
                "ticketId": ticket_id,
                "expiresIn": 60,
                "heartbeatSeconds": self.heartbeat_seconds,
                "protocol": PROTOCOL,
            },
        )

    @staticmethod
    async def _send_http_json(
        writer: asyncio.StreamWriter, status: int, payload: dict[str, Any]
    ) -> None:
        reason = {
            200: "OK",
            401: "Unauthorized",
            403: "Forbidden",
            404: "Not Found",
            409: "Conflict",
            500: "Internal Server Error",
        }.get(status, "Error")
        body = json.dumps(payload).encode("utf-8")
        response = (
            f"HTTP/1.1 {status} {reason}\r\n"
            f"Content-Type: application/json\r\n"
            f"Content-Length: {len(body)}\r\n"
            f"Connection: close\r\n\r\n"
        ).encode("latin-1") + body
        writer.write(response)
        await writer.drain()
        writer.close()
        await writer.wait_closed()

    # ------------------------------------------------------------------
    # WebSocket Step 2 Server
    # ------------------------------------------------------------------

    async def _handle_ws(self, ws: Any, *args: Any) -> None:
        ticket = _get_header(ws, "X-Webot-Stream-Ticket")
        if not ticket or ticket not in self.issued_tickets or ticket in self.consumed_tickets:
            await ws.send(
                json.dumps(
                    {
                        "version": 1,
                        "type": "error",
                        "code": "Unauthorized",
                        "status": 401,
                        "title": "Invalid or reused stream ticket",
                        "retryable": False,
                    }
                )
            )
            await ws.close()
            return

        self.consumed_tickets.append(ticket)
        ticket_data = self.issued_tickets[ticket]
        conn_id = f"conn_{uuid.uuid4().hex[:10]}"
        self._active_ws = ws
        self._active_connection_id = conn_id
        self.ws_connections.append(
            {
                "connectionId": conn_id,
                "ticket": ticket,
                "subprotocol": getattr(ws, "subprotocol", None),
                "consumerId": ticket_data["consumerId"],
            }
        )
        self._connected_event.set()

        await ws.send(
            json.dumps(
                {
                    "version": 1,
                    "type": "hello",
                    "connectionId": conn_id,
                    "deviceId": ticket_data["deviceId"],
                    "accountId": ticket_data["accountId"],
                    "consumerId": ticket_data["consumerId"],
                    "cursor": self._cursor,
                    "headCursor": self._cursor,
                    "heartbeatSeconds": self.heartbeat_seconds,
                    "maxInFlightEvents": 16,
                    "maxFrameBytes": 1024 * 1024,
                }
            )
        )

        try:
            async for raw in ws:
                frame = json.loads(raw)
                self.received_frames.append(frame)
                self._validate_client_frame(frame)

                ftype = frame.get("type")
                if ftype == "ping":
                    await ws.send(
                        json.dumps(
                            {
                                "version": 1,
                                "type": "pong",
                                "connectionId": conn_id,
                                "timestamp": frame.get("timestamp"),
                            }
                        )
                    )
                elif ftype == "pong":
                    self.pongs_received.append(frame)
                elif ftype == "ack":
                    self.acks_received.append(frame)
                    await ws.send(
                        json.dumps(
                            {
                                "version": 1,
                                "type": "acked",
                                "connectionId": conn_id,
                                "deliveryId": frame["deliveryId"],
                                "cursor": frame["cursor"],
                            }
                        )
                    )
                elif ftype == "request":
                    response_frame = self._handle_rpc(frame)
                    await ws.send(json.dumps(response_frame))
        except websockets.ConnectionClosed:
            pass
        finally:
            if self._active_ws is ws:
                self._active_ws = None
                self._connected_event.clear()

    def _validate_client_frame(self, frame: dict[str, Any]) -> None:
        ftype = frame.get("type")
        keys = set(frame.keys())
        if ftype == "ack":
            extra = keys - ALLOWED_ACK_KEYS
            if extra:
                self.frame_violations.append(f"ack extra keys: {sorted(extra)}")
        elif ftype in ("ping", "pong"):
            extra = keys - ALLOWED_PING_PONG_KEYS
            if extra:
                self.frame_violations.append(f"{ftype} extra keys: {sorted(extra)}")
        elif ftype == "request":
            extra = keys - ALLOWED_REQUEST_KEYS
            if extra:
                self.frame_violations.append(f"request extra keys: {sorted(extra)}")
            if "bodyBase64" in frame:
                self.frame_violations.append("request must omit bodyBase64 when unused")
            headers = frame.get("headers") or {}
            extra_headers = set(headers.keys()) - ALLOWED_REQUEST_HEADER_KEYS
            if extra_headers:
                self.frame_violations.append(
                    f"request headers extra keys: {sorted(extra_headers)}"
                )

    def _next_op_state(self, op_id: str) -> str:
        seq = self.op_state_sequences.get(op_id, self.default_send_sequence)
        idx = self._op_states_index.get(op_id, 0)
        if idx >= len(seq):
            return seq[-1]
        state = seq[idx]
        self._op_states_index[op_id] = idx + 1
        return state

    def _handle_rpc(self, frame: dict[str, Any]) -> dict[str, Any]:
        self.rpc_calls.append(frame)
        if self.rpc_override is not None:
            overridden = self.rpc_override(frame)
            if overridden is not None:
                return overridden

        req_id = frame["requestId"]
        op_name = frame["operationId"]
        path = frame.get("path") or {}
        body = frame.get("body") or {}

        def ok(resp_body: Any = None, *, status: int = 200, body_base64: str | None = None) -> dict[str, Any]:
            out: dict[str, Any] = {
                "version": 1,
                "type": "response",
                "requestId": req_id,
                "operationId": op_name,
                "status": status,
                "headers": {"contentType": "application/json"},
            }
            if resp_body is not None:
                out["body"] = resp_body
            if body_base64 is not None:
                out["bodyBase64"] = body_base64
            return out

        if op_name == "readWechatSelfProfileOnDevice":
            return ok(self.self_profile)

        if op_name == "querySavedConversationsOnDevice":
            return ok({"items": self.conversations})
        if op_name == "querySavedContactsOnDevice":
            return ok({"items": self.contacts})
        if op_name == "querySavedChatRoomsOnDevice":
            return ok({"items": self.chat_rooms})
        if op_name == "querySavedChatRoomMembersOnDevice":
            gid = path.get("groupId", "")
            return ok({"items": self.chat_room_members.get(gid, [])})

        if op_name in (
            "sendTextOnceOnDevice",
            "sendImageOnDevice",
            "sendVoiceOnDevice",
            "sendVideoOnDevice",
            "sendFileOnDevice",
        ):
            op_id = body["operationId"]
            self.send_op_submissions.append(op_id)
            state = self._next_op_state(op_id)
            return ok({"operationId": op_id, "state": state}, status=202)

        if op_name in (
            "readTextOperationOnDevice",
            "readImageOperationOnDevice",
            "readVoiceOperationOnDevice",
            "readVideoOperationOnDevice",
            "readFileOperationOnDevice",
        ):
            op_id = path["operationId"]
            self.read_op_polls.append((op_name, op_id))
            state = self._next_op_state(op_id)
            return ok({"operationId": op_id, "state": state}, status=200)

        if op_name == "uploadImageAssetOnDevice":
            self.uploaded_images[body["mediaId"]] = base64.b64decode(body["data"])
            return ok({"mediaId": body["mediaId"], "status": "UPLOADED"}, status=201)

        if op_name == "uploadVoiceAssetOnDevice":
            self.uploaded_voices[body["mediaId"]] = (
                base64.b64decode(body["data"]),
                int(body["durationMs"]),
            )
            return ok({"mediaId": body["mediaId"], "status": "UPLOADED"}, status=201)

        if op_name == "beginVideoAssetOnDevice":
            m_id = body["mediaId"]
            self.video_assets[m_id] = {
                "videoLength": body["videoLength"],
                "thumbnailLength": body["thumbnailLength"],
                "durationMs": body["durationMs"],
                "expectedVideoSha256": body["expectedVideoSha256"],
                "expectedThumbnailSha256": body["expectedThumbnailSha256"],
                "VIDEO": bytearray(),
                "THUMBNAIL": bytearray(),
                "revision": 1,
                "completed": False,
            }
            return ok({"mediaId": m_id, "revision": 1}, status=201)

        if op_name == "appendVideoAssetChunkOnDevice":
            m_id = path["mediaId"]
            asset = self.video_assets[m_id]
            assert body["revision"] == asset["revision"]
            part = body["part"]
            chunk = base64.b64decode(body["data"])
            assert body["offset"] == len(asset[part])
            asset[part].extend(chunk)
            asset["revision"] += 1
            return ok({"mediaId": m_id, "revision": asset["revision"]}, status=200)

        if op_name == "completeVideoAssetOnDevice":
            m_id = path["mediaId"]
            asset = self.video_assets[m_id]
            assert body["revision"] == asset["revision"]
            assert hashlib.sha256(asset["VIDEO"]).hexdigest() == asset["expectedVideoSha256"]
            assert (
                hashlib.sha256(asset["THUMBNAIL"]).hexdigest()
                == asset["expectedThumbnailSha256"]
            )
            asset["completed"] = True
            return ok({"mediaId": m_id, "completed": True}, status=200)

        if op_name == "beginFileAssetOnDevice":
            m_id = body["mediaId"]
            self.file_assets[m_id] = {
                "fileName": body["fileName"],
                "byteLength": body["byteLength"],
                "expectedSha256": body["expectedSha256"],
                "data": bytearray(),
                "revision": 1,
                "completed": False,
            }
            return ok({"mediaId": m_id, "revision": 1}, status=201)

        if op_name == "appendFileAssetChunkOnDevice":
            m_id = path["mediaId"]
            asset = self.file_assets[m_id]
            assert body["revision"] == asset["revision"]
            chunk = base64.b64decode(body["data"])
            assert body["offset"] == len(asset["data"])
            asset["data"].extend(chunk)
            asset["revision"] += 1
            return ok({"mediaId": m_id, "revision": asset["revision"]}, status=200)

        if op_name == "completeFileAssetOnDevice":
            m_id = path["mediaId"]
            asset = self.file_assets[m_id]
            assert body["revision"] == asset["revision"]
            assert hashlib.sha256(asset["data"]).hexdigest() == asset["expectedSha256"]
            asset["completed"] = True
            return ok({"mediaId": m_id, "completed": True}, status=200)

        if op_name in (
            "downloadChatImageFileOnDevice",
            "downloadChatVoiceFileOnDevice",
            "downloadChatVideoFileOnDevice",
            "downloadChatFileFileOnDevice",
        ):
            sid = path["serverId"]
            raw = self.download_assets.get(sid)
            if raw is None:
                return ok({"code": "NotFound"}, status=404)
            return ok(body_base64=base64.b64encode(raw).decode("ascii"))

        return ok({"code": "UnknownOperation", "operationId": op_name}, status=404)
