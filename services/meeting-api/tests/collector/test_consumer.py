"""Focused pending recovery tests for the transcription stream consumer."""

import asyncio
import json
from unittest.mock import AsyncMock, call

import pytest

from meeting_api.collector.consumer import (
    claim_stale_messages,
    normalize_pending_message,
    reclaim_stale_messages_periodically,
)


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
