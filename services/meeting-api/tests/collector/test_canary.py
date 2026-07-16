"""Collector health canary processor and probe contract tests."""

import json
from unittest.mock import AsyncMock, MagicMock, call, patch

import pytest

from meeting_api.collector.canary import (
    CollectorCanaryAckMismatch,
    CollectorCanaryTimeout,
    collector_canary_ack_key,
    collector_canary_ack_value,
    is_collector_canary_stream_message,
    process_collector_canary,
    run_collector_canary_probe,
)
from meeting_api.collector.processors import (
    MeetingTokenValidation,
    process_stream_message,
)

NOW_MS = 1_750_000_000_000
NONCE = "b" * 32


def canary_payload(**overrides):
    payload = {
        "type": "collector_health_canary",
        "version": 1,
        "nonce": NONCE,
        "issued_at_ms": NOW_MS,
        "expires_at_ms": NOW_MS + 20_000,
        "ack_ttl_seconds": 60,
    }
    payload.update(overrides)
    return payload


@pytest.mark.asyncio
async def test_valid_canary_sets_only_scoped_ttl_ack():
    redis_c = AsyncMock()

    result = await process_collector_canary(
        canary_payload(),
        redis_c,
        now_ms=NOW_MS + 1,
    )

    assert result is True
    redis_c.set.assert_awaited_once_with(
        collector_canary_ack_key(NONCE),
        collector_canary_ack_value(NONCE),
        ex=60,
    )
    assert redis_c.method_calls == [
        call.set(
            collector_canary_ack_key(NONCE),
            collector_canary_ack_value(NONCE),
            ex=60,
        )
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "payload",
    [
        canary_payload(expires_at_ms=NOW_MS),
        canary_payload(nonce="not-a-valid-nonce"),
        canary_payload(version="1"),
    ],
)
async def test_expired_or_malformed_canary_is_safely_consumable_without_ack(payload):
    redis_c = AsyncMock()

    result = await process_collector_canary(payload, redis_c, now_ms=NOW_MS + 1)

    assert result is True
    redis_c.set.assert_not_awaited()
    assert redis_c.method_calls == []


def test_only_full_canary_schema_is_eligible_for_post_xack_stream_cleanup():
    malformed = {"type": "collector_health_canary", "version": 1, "nonce": NONCE}
    expired = canary_payload(expires_at_ms=NOW_MS + 1)

    assert not is_collector_canary_stream_message({"payload": json.dumps(malformed)})
    assert is_collector_canary_stream_message({"payload": json.dumps(expired)})


@pytest.mark.asyncio
async def test_stream_canary_bypasses_database_session():
    redis_c = AsyncMock()
    payload = canary_payload(
        issued_at_ms=NOW_MS - 1_000,
        expires_at_ms=NOW_MS + 60_000,
    )

    with patch("meeting_api.collector.canary.time.time", return_value=NOW_MS / 1000):
        with patch("meeting_api.collector.processors.async_session_local") as session:
            result = await process_stream_message(
                "health-message",
                {"payload": json.dumps(payload)},
                redis_c,
            )

    assert result is True
    session.assert_not_called()
    redis_c.set.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "payload",
    [
        canary_payload(expires_at_ms=NOW_MS),
        canary_payload(nonce="malformed"),
    ],
)
async def test_invalid_stream_canary_bypasses_database_and_creates_no_ack(payload):
    redis_c = AsyncMock()

    with patch("meeting_api.collector.canary.time.time", return_value=NOW_MS / 1000):
        with patch("meeting_api.collector.processors.async_session_local") as session:
            result = await process_stream_message(
                "invalid-health-message",
                {"payload": json.dumps(payload)},
                redis_c,
            )

    assert result is True
    session.assert_not_called()
    redis_c.set.assert_not_awaited()


@pytest.mark.asyncio
async def test_ordinary_transcription_processing_is_unchanged():
    redis_c = AsyncMock()
    redis_c.pipeline = MagicMock()
    pipe = AsyncMock()
    pipe.sadd = MagicMock()
    pipe.expire = MagicMock()
    pipe.hset = MagicMock()
    pipe.execute = AsyncMock(return_value=[1, True, 1])
    pipe.__aenter__ = AsyncMock(return_value=pipe)
    pipe.__aexit__ = AsyncMock(return_value=False)
    redis_c.pipeline.return_value = pipe
    payload = {
        "type": "transcription",
        "token": "valid-token",
        "uid": "session-1",
        "segments": [
            {
                "segment_id": "segment-1",
                "start": 0.0,
                "end": 1.0,
                "text": "ordinary transcript",
                "speaker": "Alice",
            }
        ],
    }
    db = AsyncMock()
    session_context = MagicMock()
    session_context.__aenter__ = AsyncMock(return_value=db)
    session_context.__aexit__ = AsyncMock(return_value=False)

    with patch(
        "meeting_api.collector.processors.validate_meeting_token",
        return_value=MeetingTokenValidation(
            claims={"meeting_id": 42},
            expired=False,
        ),
    ):
        with patch(
            "meeting_api.collector.processors.async_session_local",
            return_value=session_context,
        ) as session:
            result = await process_stream_message(
                "ordinary-message",
                {"payload": json.dumps(payload)},
                redis_c,
            )

    assert result is True
    session.assert_called_once()
    pipe.hset.assert_called_once()
    redis_c.set.assert_not_awaited()


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


class FakeProbeRedis:
    def __init__(self, acknowledgement="valid"):
        self.acknowledgement = acknowledgement
        self.payload = None
        self.message_id = b"100-1"
        self.deleted_keys = []
        self.deleted_stream_ids = []

    def xadd(self, stream, fields):
        self.stream = stream
        self.payload = json.loads(fields["payload"])
        return self.message_id

    def get(self, key):
        if self.acknowledgement is None:
            return None
        if self.acknowledgement == "valid":
            return collector_canary_ack_value(self.payload["nonce"])
        return self.acknowledgement

    def xpending_range(self, stream, group, min, max, count):
        self.group = group
        assert stream == self.stream
        assert min == self.message_id
        assert max == self.message_id
        assert count == 1
        return []

    def delete(self, key):
        self.deleted_keys.append(key)

    def xdel(self, stream, message_id):
        self.deleted_stream_ids.append((stream, message_id))


def run_probe(client, clock):
    return run_collector_canary_probe(
        client,
        stream="transcription_segments",
        group="collector_group",
        timeout_seconds=1.0,
        poll_seconds=0.25,
        ack_ttl_seconds=30,
        sleep=clock.sleep,
        monotonic=clock.monotonic,
        wall_clock=lambda: NOW_MS / 1000,
        nonce_factory=lambda: NONCE,
    )


def test_probe_requires_matching_ack_and_completed_group_xack_then_cleans_up():
    client = FakeProbeRedis()

    run_probe(client, FakeClock())

    assert client.payload["type"] == "collector_health_canary"
    assert client.payload["version"] == 1
    assert client.deleted_keys == [collector_canary_ack_key(NONCE)]
    assert client.deleted_stream_ids == [("transcription_segments", b"100-1")]


def test_probe_timeout_is_hard_failure_and_does_not_delete_unacked_stream_entry():
    client = FakeProbeRedis(acknowledgement=None)

    with pytest.raises(CollectorCanaryTimeout):
        run_probe(client, FakeClock())

    assert client.deleted_keys == [collector_canary_ack_key(NONCE)]
    assert client.deleted_stream_ids == []


def test_probe_rejects_malformed_or_mismatched_ack():
    client = FakeProbeRedis(acknowledgement="wrong-ack")

    with pytest.raises(CollectorCanaryAckMismatch):
        run_probe(client, FakeClock())

    assert client.deleted_stream_ids == []
