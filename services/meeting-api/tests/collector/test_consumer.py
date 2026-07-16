"""Focused pending recovery tests for the transcription stream consumer."""

import asyncio
import base64
import hashlib
import hmac
import json
from unittest.mock import AsyncMock, call, patch

import pytest

from meeting_api.collector.consumer import (
    claim_stale_messages,
    normalize_pending_message,
    reclaim_stale_messages_periodically,
)
from meeting_api.collector.processors import process_stream_message


def _meeting_token(secret: str, *, meeting_id: int = 42) -> str:
    header = {"alg": "HS256", "typ": "JWT"}
    claims = {
        "meeting_id": meeting_id,
        "scope": "transcribe:write",
        "iss": "meeting-api",
        "aud": "transcription-collector",
        "exp": 1,
    }

    def encode(value: dict) -> str:
        raw = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
        return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()

    header_b64 = encode(header)
    claims_b64 = encode(claims)
    signing_input = f"{header_b64}.{claims_b64}".encode()
    signature = hmac.new(secret.encode(), signing_input, hashlib.sha256).digest()
    signature_b64 = base64.urlsafe_b64encode(signature).rstrip(b"=").decode()
    return f"{header_b64}.{claims_b64}.{signature_b64}"


async def _reclaim_payload(payload: dict) -> tuple[object, AsyncMock]:
    redis_c = AsyncMock()
    redis_c.xpending_range.return_value = [
        {"message_id": "5-0", "time_since_delivered": 90_000}
    ]
    redis_c.xclaim.return_value = [("5-0", {"payload": json.dumps(payload)})]
    redis_c.xack.return_value = 1
    with patch(
        "meeting_api.collector.processors.async_session_local"
    ) as mock_session_ctx:
        mock_session_ctx.return_value.__aenter__ = AsyncMock(return_value=AsyncMock())
        mock_session_ctx.return_value.__aexit__ = AsyncMock(return_value=False)
        result = await claim_stale_messages(
            redis_c,
            timeout_ms=60_000,
            processor=process_stream_message,
        )
    return result, redis_c


def test_pending_metadata_prefers_redis_py_time_since_delivered():
    pending = normalize_pending_message(
        {
            "message_id": b"1700000000000-1",
            "time_since_delivered": 61_001,
            "idle": 1,
        }
    )

    assert pending is not None
    assert pending.message_id == "1700000000000-1"
    assert pending.idle_ms == 61_001


def test_pending_metadata_accepts_legacy_idle_key():
    pending = normalize_pending_message(
        {"message_id": "1700000000000-2", "idle": 75_000}
    )

    assert pending is not None
    assert pending.idle_ms == 75_000


@pytest.mark.asyncio
async def test_reclaim_filters_fresh_and_processes_and_acks_only_stale():
    redis_c = AsyncMock()
    redis_c.xpending_range.return_value = [
        {
            "message_id": "1-0",
            "time_since_delivered": 59_999,
            "times_delivered": 1,
        },
        {
            "message_id": b"2-0",
            "time_since_delivered": 60_001,
            "times_delivered": 1,
        },
    ]
    redis_c.xclaim.return_value = [(b"2-0", {b"payload": b"{}"})]
    redis_c.xack.return_value = 1
    processor = AsyncMock(return_value=True)

    result = await claim_stale_messages(
        redis_c,
        timeout_ms=60_000,
        batch_size=10,
        processor=processor,
    )

    assert result.inspected == 2
    assert result.stale == 1
    assert result.claimed == 1
    assert result.processed == 1
    assert result.acknowledged == 1
    assert result.errors == 0
    assert redis_c.xclaim.await_args.kwargs["message_ids"] == ["2-0"]
    assert redis_c.xpending_range.await_args.kwargs["idle"] == 60_001
    processor.assert_awaited_once_with("2-0", {"payload": "{}"}, redis_c)
    redis_c.xack.assert_awaited_once()
    redis_c.xdel.assert_not_awaited()


@pytest.mark.asyncio
async def test_failed_reclaimed_processing_is_left_pending():
    redis_c = AsyncMock()
    redis_c.xpending_range.return_value = [
        {"message_id": "3-0", "time_since_delivered": 90_000}
    ]
    redis_c.xclaim.return_value = [("3-0", {"payload": "{}"})]
    processor = AsyncMock(return_value=False)

    result = await claim_stale_messages(
        redis_c,
        timeout_ms=60_000,
        processor=processor,
    )

    assert result.processed == 1
    assert result.acknowledged == 0
    assert result.errors == 1
    redis_c.xack.assert_not_awaited()
    redis_c.xdel.assert_not_awaited()


@pytest.mark.asyncio
async def test_reclaim_acks_authentic_expired_internal_token():
    secret = "synthetic-admin-secret"
    payload = {
        "type": "transcription",
        "meeting_id": "42",
        "token": _meeting_token(secret),
        "segments": [],
    }
    with patch.dict("os.environ", {"ADMIN_TOKEN": secret}, clear=True):
        result, redis_c = await _reclaim_payload(payload)

    assert result.acknowledged == 1
    assert result.errors == 0
    redis_c.xack.assert_awaited_once()


@pytest.mark.asyncio
async def test_reclaim_leaves_invalid_signature_pending():
    secret = "synthetic-admin-secret"
    token = _meeting_token(secret)
    token = token[:-1] + ("A" if token[-1] != "A" else "B")
    payload = {
        "type": "transcription",
        "meeting_id": 42,
        "token": token,
        "segments": [],
    }
    with patch.dict("os.environ", {"ADMIN_TOKEN": secret}, clear=True):
        result, redis_c = await _reclaim_payload(payload)

    assert result.acknowledged == 0
    assert result.errors == 1
    redis_c.xack.assert_not_awaited()


@pytest.mark.asyncio
async def test_reclaim_leaves_authenticated_meeting_mismatch_pending():
    secret = "synthetic-admin-secret"
    payload = {
        "type": "transcription",
        "meeting_id": 43,
        "token": _meeting_token(secret, meeting_id=42),
        "segments": [],
    }
    with patch.dict("os.environ", {"ADMIN_TOKEN": secret}, clear=True):
        result, redis_c = await _reclaim_payload(payload)

    assert result.acknowledged == 0
    assert result.errors == 1
    redis_c.xack.assert_not_awaited()


@pytest.mark.asyncio
async def test_successful_reclaimed_canary_is_deleted_only_after_xack():
    redis_c = AsyncMock()
    redis_c.xpending_range.return_value = [
        {"message_id": "4-0", "time_since_delivered": 90_000}
    ]
    payload = json.dumps(
        {
            "type": "collector_health_canary",
            "version": 1,
            "nonce": "a" * 32,
            "issued_at_ms": 1_750_000_000_000,
            "expires_at_ms": 1_750_000_020_000,
            "ack_ttl_seconds": 60,
        }
    )
    redis_c.xclaim.return_value = [("4-0", {"payload": payload})]
    redis_c.xack.return_value = 1
    processor = AsyncMock(return_value=True)

    await claim_stale_messages(redis_c, processor=processor)

    assert redis_c.xack.await_count == 1
    assert redis_c.xdel.await_count == 1
    assert redis_c.method_calls.index(
        call.xack("transcription_segments", "collector_group", "4-0")
    ) < redis_c.method_calls.index(call.xdel("transcription_segments", "4-0"))


@pytest.mark.asyncio
async def test_periodic_reclaim_is_sequential_and_cancellation_safe():
    calls = 0
    active = 0
    max_active = 0

    async def reclaim_pass(_redis_c):
        nonlocal calls, active, max_active
        calls += 1
        active += 1
        max_active = max(max_active, active)
        await asyncio.sleep(0)
        active -= 1

    async def controlled_sleep(_seconds):
        if calls >= 3:
            raise asyncio.CancelledError
        await asyncio.sleep(0)

    with pytest.raises(asyncio.CancelledError):
        await reclaim_stale_messages_periodically(
            AsyncMock(),
            interval_seconds=0.1,
            reclaim_pass=reclaim_pass,
            sleep=controlled_sleep,
        )

    assert calls == 3
    assert max_active == 1
    assert active == 0


@pytest.mark.asyncio
async def test_periodic_reclaim_isolates_pass_errors():
    calls = 0

    async def reclaim_pass(_redis_c):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("isolated test failure")

    async def controlled_sleep(_seconds):
        if calls >= 2:
            raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await reclaim_stale_messages_periodically(
            AsyncMock(),
            reclaim_pass=reclaim_pass,
            sleep=controlled_sleep,
        )

    assert calls == 2
