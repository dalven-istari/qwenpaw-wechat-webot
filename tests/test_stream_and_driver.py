"""Unit and integration tests for ``qwenpaw-wechat-webot``."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest

from qwenpaw_wechat_webot import (
    ChannelDeliveryError,
    DeliveryContext,
    EventDeduplicator,
    FatalStreamError,
    InboundEvent,
    ManageRequest,
    OutboundMessage,
    WeChatWebotDriver,
    WebotConfig,
    WebotStreamClient,
    normalize_event,
)
from tests.mock_stream_server import MockStreamServer, PROTOCOL

REPO_ROOT = Path(__file__).resolve().parent.parent


def _make_config(server: MockStreamServer, **overrides: Any) -> dict[str, Any]:
    cfg: dict[str, Any] = {
        "base_url": server.base_url,
        "api_key": server.expected_api_key,
        "device_id": server.expected_device_id,
        "account_id": server.expected_account_id,
        "consumer_id": "qwenpaw_test_consumer_01",
        "group_require_mention": True,
        "subscriptions": ["MESSAGE"],
        "poll_interval_ms": 10,
        "poll_max_attempts": 4,
        "reconnect_base_delay_ms": 20,
        "reconnect_max_delay_ms": 100,
    }
    cfg.update(overrides)
    return cfg


def test_manifests_and_config_validation() -> None:
    plugin = json.loads((REPO_ROOT / "plugin.json").read_text(encoding="utf-8"))
    assert plugin["id"] == "wechat-webot"
    assert plugin["name"] == "WeChat (WebOT)"
    assert plugin["type"] == "channel"
    assert plugin["sdk"]["version"] == "1.2.0"
    assert plugin["entry"] == "qwenpaw_wechat_webot.driver:WeChatWebotDriver"

    channel = json.loads((REPO_ROOT / "channel.json").read_text(encoding="utf-8"))
    assert channel["schema_version"] == 3
    assert channel["channel_key"] == "wechat_webot"
    assert channel["process_mode"] == "runner_process"
    assert channel["x-qwenpaw-exclusive-resources"] == [
        ["base_url", "device_id", "account_id"]
    ]
    props = channel["config_schema"]["properties"]
    for key in (
        "base_url",
        "api_key",
        "device_id",
        "account_id",
        "consumer_id",
        "group_require_mention",
        "subscriptions",
        "poll_interval_ms",
        "poll_max_attempts",
    ):
        assert key in props

    cfg = WebotConfig(
        base_url="https://api.wechatwe.bot/",
        api_key="sk_test",
        device_id="dev_1",
        account_id="acct/with space",
        consumer_id="valid_consumer_1234",
    )
    assert (
        cfg.ticket_exchange_url()
        == "https://api.wechatwe.bot/stream/v1/devices/dev_1/accounts/acct%2Fwith%20space/connections/open"
    )

    with pytest.raises(ValueError, match="consumer_id"):
        WebotConfig(
            base_url="https://api.wechatwe.bot",
            api_key="sk_test",
            device_id="dev_1",
            account_id="acct_1",
            consumer_id="too_short",
        )


def test_normalize_dm_group_mentions_quotes_and_dedup() -> None:
    dedup = EventDeduplicator()

    dm = normalize_event(
        {
            "eventId": "ev_1",
            "serverId": "srv_1",
            "conversationId": "wxid_alice",
            "senderId": "wxid_alice",
            "senderName": "Alice",
            "text": "Hello bot",
            "timestampMs": 1700000000000,
            "quote": {"serverId": "srv_0", "senderId": "wxid_bot_self", "text": "Hi"},
        },
        device_id="dev-001",
        account_id="acct-001",
        self_id="wxid_bot_self",
        self_names=("WebOTBot",),
        deduplicator=dedup,
    )
    assert dm is not None
    assert dm.is_group is False
    assert dm.text == "Hello bot"
    assert dm.quote == {
        "serverId": "srv_0",
        "senderId": "wxid_bot_self",
        "text": "Hi",
        "type": None,
    }

    # Duplicate by eventId or serverId is dropped
    assert (
        normalize_event(
            {"eventId": "ev_1", "conversationId": "wxid_alice", "text": "dup"},
            device_id="dev-001",
            account_id="acct-001",
            deduplicator=dedup,
        )
        is None
    )
    assert (
        normalize_event(
            {"eventId": "ev_new", "serverId": "srv_1", "conversationId": "wxid_alice", "text": "dup"},
            device_id="dev-001",
            account_id="acct-001",
            deduplicator=dedup,
        )
        is None
    )

    # Group message without @mention is dropped when group_require_mention=True
    assert (
        normalize_event(
            {
                "eventId": "ev_grp_1",
                "serverId": "srv_grp_1",
                "conversationId": "123456@chatroom",
                "senderId": "wxid_alice",
                "text": "Random chatter",
            },
            device_id="dev-001",
            account_id="acct-001",
            self_id="wxid_bot_self",
            self_names=("WebOTBot",),
            group_require_mention=True,
            deduplicator=dedup,
        )
        is None
    )

    # Group message with @nickname in text is accepted
    grp_mentioned = normalize_event(
        {
            "eventId": "ev_grp_2",
            "serverId": "srv_grp_2",
            "conversationId": "123456@chatroom",
            "senderId": "wxid_alice",
            "text": "@WebOTBot\u2005what is the status?",
        },
        device_id="dev-001",
        account_id="acct-001",
        self_id="wxid_bot_self",
        self_names=("WebOTBot",),
        group_require_mention=True,
        deduplicator=dedup,
    )
    assert grp_mentioned is not None
    assert grp_mentioned.is_group is True
    assert grp_mentioned.mentioned_self is True

    # Group message with explicit mention list containing self_id
    grp_by_list = normalize_event(
        {
            "eventId": "ev_grp_3",
            "serverId": "srv_grp_3",
            "conversationId": "123456@chatroom",
            "senderId": "wxid_bob",
            "text": "Please check",
            "mentions": ["wxid_bot_self"],
        },
        device_id="dev-001",
        account_id="acct-001",
        self_id="wxid_bot_self",
        group_require_mention=True,
        deduplicator=dedup,
    )
    assert grp_by_list is not None
    assert grp_by_list.mentioned_self is True
    assert grp_by_list.mentions == ["wxid_bot_self"]

    # Self-echo is dropped
    assert (
        normalize_event(
            {
                "eventId": "ev_echo",
                "conversationId": "wxid_alice",
                "fromSelf": True,
                "text": "echo",
            },
            device_id="dev-001",
            account_id="acct-001",
            deduplicator=dedup,
        )
        is None
    )


async def test_handshake_ping_pong_and_event_ack_acked() -> None:
    server = MockStreamServer()
    await server.start()
    received: list[InboundEvent] = []
    acked_frames: list[dict[str, Any]] = []

    driver = WeChatWebotDriver(_make_config(server), on_event=received.append)
    driver.client._on_acked = acked_frames.append

    try:
        await driver.start()
        assert driver.client.is_connected
        assert driver.self_id == "wxid_bot_self"

        # Verify Step 1 request contract
        req = server.ticket_requests[0]
        assert req["headers"]["authorization"] == "Bearer test-api-key"
        assert req["body"] == {
            "consumerId": "qwenpaw_test_consumer_01",
            "subscriptions": ["MESSAGE"],
            "clientMeta": {"name": "qwenpaw-wechat-webot", "version": "0.1.0"},
        }
        # Verify Step 2 subprotocol
        assert server.ws_connections[0]["subprotocol"] == PROTOCOL

        # Server ping -> Client pong
        await server.push_ping(timestamp=424242)
        await asyncio.sleep(0.05)
        assert any(p["timestamp"] == 424242 for p in server.pongs_received)

        # Client ping -> Server pong
        await driver.client.send_ping(timestamp=999)

        # Push DM + unmentioned group + mentioned group
        del_id, cursor = await server.push_event_delivery(
            [
                {
                    "eventId": "e1",
                    "serverId": "s1",
                    "conversationId": "wxid_alice",
                    "senderId": "wxid_alice",
                    "text": "hi from DM",
                },
                {
                    "eventId": "e2",
                    "serverId": "s2",
                    "conversationId": "123456@chatroom",
                    "senderId": "wxid_bob",
                    "text": "not for bot",
                },
                {
                    "eventId": "e3",
                    "serverId": "s3",
                    "conversationId": "123456@chatroom",
                    "senderId": "wxid_bob",
                    "text": "@WebOTBot ping",
                    "mentions": ["wxid_bot_self"],
                },
            ]
        )
        await asyncio.sleep(0.1)

        assert [e.event_id for e in received] == ["e1", "e3"]
        assert len(server.acks_received) == 1
        assert server.acks_received[0]["deliveryId"] == del_id
        assert server.acks_received[0]["cursor"] == cursor
        assert len(acked_frames) == 1
        assert acked_frames[0]["deliveryId"] == del_id
        assert driver.client.last_acked_cursor == cursor
        assert server.frame_violations == []
    finally:
        await driver.stop()
        await server.stop()


async def test_ack_not_sent_when_durable_handoff_fails() -> None:
    server = MockStreamServer()
    await server.start()

    async def failing_handler(_frame: dict[str, Any]) -> None:
        raise RuntimeError("disk write failed")

    client = WebotStreamClient(
        WebotConfig.from_dict(_make_config(server)),
        event_handler=failing_handler,
    )
    try:
        await client.start(auto_reconnect=False)
        await server.push_event_delivery(
            [{"eventId": "e_fail", "conversationId": "wxid_alice", "text": "boom"}]
        )
        await asyncio.sleep(0.1)
        assert server.acks_received == []
    finally:
        await client.stop()
        await server.stop()


async def test_text_media_lists_and_downloads_rpc() -> None:
    server = MockStreamServer()
    await server.start()
    driver = WeChatWebotDriver(
        _make_config(server, chunk_size_bytes=5),
    )

    try:
        await driver.start()

        # Target resolution via remark
        assert await driver.resolve_target("Alice Work") == "wxid_alice"
        assert await driver.resolve_target("Ops Room") == "999888@chatroom"

        # Directory lists
        members_resp = await driver.client.query_saved_chat_room_members("123456@chatroom")
        assert len(members_resp.body["items"]) == 2

        # Text send with DeliveryContext
        ctx = DeliveryContext(delivery_id="d_txt")
        txt_res = await driver.send(
            OutboundMessage(target="Alice Work", text="Hello!", operation_id="op_txt_1"),
            context=ctx,
        )
        assert txt_res["state"] == "SENT"
        assert txt_res["peer"] == "wxid_alice"
        assert ctx.prepared_steps[0]["idempotency_key"] == "op_txt_1"
        assert ctx.progress_records[-1]["state"] == "SENT"

        # Image send
        img_res = await driver.send(
            OutboundMessage(
                target="wxid_alice",
                media_type="image",
                media_bytes=b"PNG_BYTES",
                media_id="img_1",
                operation_id="op_img_1",
            )
        )
        assert img_res["state"] == "SENT"
        assert server.uploaded_images["img_1"] == b"PNG_BYTES"

        # Voice send
        voc_res = await driver.send(
            OutboundMessage(
                target="wxid_alice",
                media_type="voice",
                media_bytes=b"VOICE_BYTES",
                duration_ms=3400,
                media_id="voc_1",
                operation_id="op_voc_1",
            )
        )
        assert voc_res["state"] == "SENT"
        assert server.uploaded_voices["voc_1"] == (b"VOICE_BYTES", 3400)

        # Chunked video send (verifies multi-chunk append, revision, SHA-256)
        vid_res = await driver.send(
            OutboundMessage(
                target="123456@chatroom",
                media_type="video",
                media_bytes=b"0123456789ABCDEF",
                thumbnail_bytes=b"THUMB_DATA",
                duration_ms=5000,
                media_id="vid_1",
                operation_id="op_vid_1",
            )
        )
        assert vid_res["state"] == "SENT"
        assert server.video_assets["vid_1"]["completed"] is True

        # Chunked file send (verifies multi-chunk append, revision, SHA-256)
        fil_res = await driver.send(
            OutboundMessage(
                target="wxid_alice",
                media_type="file",
                file_name="report.pdf",
                media_bytes=b"HELLO_WORLD_FILE_BYTES",
                media_id="fil_1",
                operation_id="op_fil_1",
            )
        )
        assert fil_res["state"] == "SENT"
        assert server.file_assets["fil_1"]["completed"] is True
        assert server.file_assets["fil_1"]["fileName"] == "report.pdf"

        # Inbound downloads
        assert await driver.download_media("image", "srv_img_1") == b"\x89PNGfakeimage"
        assert await driver.download_media("voice", "srv_voc_1") == b"SILKfakevoice"
        assert await driver.download_media("video", "srv_vid_1") == b"MP4fakevideo"
        assert await driver.download_media("file", "srv_fil_1") == b"PDFfakefile"

        assert server.frame_violations == []
    finally:
        await driver.stop()
        await server.stop()


async def test_unknown_send_op_polls_same_operation_id_and_raises() -> None:
    server = MockStreamServer()
    server.op_state_sequences["op_ambig_1"] = [
        "QUEUED",
        "MAY_HAVE_SENT",
        "UNKNOWN",
        "UNKNOWN",
        "UNKNOWN",
    ]
    await server.start()
    driver = WeChatWebotDriver(_make_config(server, poll_interval_ms=5, poll_max_attempts=3))
    ctx = DeliveryContext(delivery_id="d_ambig")

    try:
        await driver.start()
        with pytest.raises(ChannelDeliveryError) as exc_info:
            await driver.send(
                OutboundMessage(
                    target="wxid_alice",
                    text="Important message",
                    operation_id="op_ambig_1",
                ),
                context=ctx,
            )

        assert exc_info.value.side_effect_possible is True
        assert exc_info.value.code == "UNKNOWN"
        # Submitted exactly ONCE — NEVER generated a new operationId!
        assert server.send_op_submissions == ["op_ambig_1"]
        assert server.read_op_polls == [
            ("readTextOperationOnDevice", "op_ambig_1"),
            ("readTextOperationOnDevice", "op_ambig_1"),
            ("readTextOperationOnDevice", "op_ambig_1"),
        ]
        assert ctx.progress_records[-1]["detail"]["sideEffectPossible"] is True
    finally:
        await driver.stop()
        await server.stop()


async def test_may_have_sent_recovers_to_sent_same_operation_id() -> None:
    server = MockStreamServer()
    server.op_state_sequences["op_recover_1"] = ["MAY_HAVE_SENT", "UNKNOWN", "SENT"]
    await server.start()
    driver = WeChatWebotDriver(_make_config(server, poll_interval_ms=5, poll_max_attempts=5))

    try:
        await driver.start()
        result = await driver.send(
            OutboundMessage(
                target="wxid_alice",
                text="Retry-safe message",
                operation_id="op_recover_1",
            )
        )
        assert result["state"] == "SENT"
        assert server.send_op_submissions == ["op_recover_1"]
        assert len(server.read_op_polls) == 2
        assert all(op_id == "op_recover_1" for _, op_id in server.read_op_polls)
    finally:
        await driver.stop()
        await server.stop()


async def test_manage_connection_verify() -> None:
    server = MockStreamServer()
    await server.start()

    try:
        resp = await WeChatWebotDriver.manage(
            ManageRequest(action="connection.verify", config=_make_config(server))
        )
        assert resp.ok is True
        assert resp.data["profile"]["wxid"] == "wxid_bot_self"

        # Invalid API key returns ok=False with 401
        bad = await WeChatWebotDriver.manage(
            ManageRequest(
                action="connection.verify",
                config=_make_config(server, api_key="wrong-key"),
            )
        )
        assert bad.ok is False
        assert bad.status == 401

        # Unsupported action
        unknown = await WeChatWebotDriver.manage(
            ManageRequest(action="unsupported.action", config={})
        )
        assert unknown.ok is False
        assert unknown.code == "UNSUPPORTED_ACTION"
    finally:
        await server.stop()


async def test_reconnect_requests_fresh_ticket_on_retryable_close() -> None:
    server = MockStreamServer()
    await server.start()
    driver = WeChatWebotDriver(_make_config(server))

    try:
        await driver.start()
        assert len(server.ticket_requests) == 1
        first_ticket = server.ws_connections[0]["ticket"]

        await server.push_close(
            code=1012, reason="Rolling restart", retryable=True, retry_after_ms=20
        )

        # Wait for reconnect with a fresh ticket
        for _ in range(50):
            if len(server.ws_connections) >= 2:
                break
            await asyncio.sleep(0.02)

        assert len(server.ticket_requests) >= 2
        assert len(server.ws_connections) >= 2
        second_ticket = server.ws_connections[1]["ticket"]
        assert second_ticket != first_ticket
        assert driver.client.is_connected
    finally:
        await driver.stop()
        await server.stop()


async def test_fatal_stop_on_409_consumer_occupied() -> None:
    server = MockStreamServer()
    server.ticket_error_response = (
        409,
        {
            "code": "StreamConsumerOccupied",
            "title": "Consumer already connected",
            "detail": "Another session owns consumerId",
        },
    )
    await server.start()
    fatal_seen: list[FatalStreamError] = []
    driver = WeChatWebotDriver(
        _make_config(server),
        on_fatal_error=fatal_seen.append,
    )

    try:
        with pytest.raises(FatalStreamError) as exc_info:
            await driver.start()

        assert exc_info.value.status == 409
        assert exc_info.value.code == "StreamConsumerOccupied"
        assert exc_info.value.retryable is False
        # Must NOT retry on 409!
        await asyncio.sleep(0.15)
        assert len(server.ticket_requests) == 1
        assert len(fatal_seen) == 1
    finally:
        await driver.stop()
        await server.stop()


async def test_fatal_stop_on_ws_close_retryable_false() -> None:
    server = MockStreamServer()
    await server.start()
    fatal_seen: list[FatalStreamError] = []
    driver = WeChatWebotDriver(
        _make_config(server),
        on_fatal_error=fatal_seen.append,
    )

    try:
        await driver.start()
        assert len(server.ticket_requests) == 1

        await server.push_close(
            code="StreamConsumerOccupied",
            reason="Taken over by another consumer",
            retryable=False,
        )
        await driver.client.wait_until_stopped(timeout=3.0)
        await asyncio.sleep(0.1)

        # Must NOT reconnect after retryable=false!
        assert len(server.ticket_requests) == 1
        assert driver.client.fatal_error is not None
        assert driver.client.fatal_error.retryable is False
        assert len(fatal_seen) == 1
    finally:
        await driver.stop()
        await server.stop()


async def test_error_frame_retryable_reconnects_and_scoped_error_keeps_connection() -> None:
    server = MockStreamServer()
    await server.start()
    driver = WeChatWebotDriver(_make_config(server))

    def fail_once_rpc(frame: dict[str, Any]) -> dict[str, Any] | None:
        if frame.get("operationId") == "querySavedContactsOnDevice":
            server.rpc_override = None
            return {
                "version": 1,
                "type": "error",
                "requestId": frame["requestId"],
                "code": "RateLimited",
                "status": 429,
                "title": "Too many requests",
                "retryable": True,
            }
        return None

    try:
        await driver.start()
        assert len(server.ticket_requests) == 1

        # Scoped RPC error fails only that request and keeps the socket alive
        server.rpc_override = fail_once_rpc
        with pytest.raises(Exception, match="RateLimited"):
            await driver.client.query_saved_contacts()
        assert driver.client.is_connected
        assert len(server.ticket_requests) == 1

        # Stream-level retryable error triggers reconnect with fresh ticket
        await server.push_frame(
            {
                "version": 1,
                "type": "error",
                "code": "UpstreamRestart",
                "status": 503,
                "title": "Upstream temporarily unavailable",
                "retryable": True,
            }
        )
        for _ in range(50):
            if len(server.ws_connections) >= 2:
                break
            await asyncio.sleep(0.02)

        assert len(server.ticket_requests) >= 2
        assert server.ws_connections[1]["ticket"] != server.ws_connections[0]["ticket"]
        assert driver.client.is_connected
    finally:
        await driver.stop()
        await server.stop()


async def test_fatal_stop_on_401_and_403_ticket_exchange() -> None:
    for status, code in ((401, "Unauthorized"), (403, "Forbidden")):
        server = MockStreamServer()
        server.ticket_error_response = (
            status,
            {"code": code, "title": f"Error {status}"},
        )
        await server.start()
        driver = WeChatWebotDriver(_make_config(server))
        try:
            with pytest.raises(FatalStreamError) as exc_info:
                await driver.start()
            assert exc_info.value.status == status
            assert exc_info.value.retryable is False
            await asyncio.sleep(0.1)
            assert len(server.ticket_requests) == 1
        finally:
            await driver.stop()
            await server.stop()
