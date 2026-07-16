"""Unit tests for collector/db_writer.py.

Tests create_transcription_object and the Redis-to-Postgres background processor.
"""
import pytest
import json
from unittest.mock import AsyncMock, MagicMock, patch
from datetime import datetime, timedelta, timezone


class TestCreateTranscriptionObject:
    def test_basic_fields(self):
        from meeting_api.collector.db_writer import create_transcription_object

        t = create_transcription_object(
            meeting_id=1, start=0.0, end=5.0, text="Hello world",
            language="en", session_uid="sess-1", mapped_speaker_name="Alice",
            segment_id="seg-1"
        )

        assert t.meeting_id == 1
        assert t.start_time == 0.0
        assert t.end_time == 5.0
        assert t.text == "Hello world"
        assert t.language == "en"
        assert t.session_uid == "sess-1"
        assert t.speaker == "Alice"
        assert t.segment_id == "seg-1"
        assert t.created_at is not None

    def test_none_optional_fields(self):
        from meeting_api.collector.db_writer import create_transcription_object

        t = create_transcription_object(
            meeting_id=1, start=0.0, end=1.0, text="text",
            language=None, session_uid=None, mapped_speaker_name=None
        )

        assert t.language is None
        assert t.session_uid is None
        assert t.speaker is None
        assert t.segment_id is None


@pytest.mark.asyncio
async def test_live_writer_serializes_against_deferred_final_source():
    from meeting_api.collector.db_writer import (
        create_transcription_object,
        store_transcription_unless_deferred_final,
    )
    from meeting_api.models import DEFERRED_TRANSCRIPTION_SOURCE

    transcription = create_transcription_object(
        meeting_id=1,
        start=0.0,
        end=1.0,
        text="parameterized content",
        language="en",
        session_uid="sess-1",
        mapped_speaker_name="Speaker",
        segment_id="seg-1",
    )
    db = AsyncMock()
    insert_result = MagicMock()
    insert_result.first.return_value = (123,)
    db.execute = AsyncMock(return_value=insert_result)

    stored = await store_transcription_unless_deferred_final(db, transcription)

    statement, params = db.execute.await_args.args
    sql = str(statement)
    assert "FOR UPDATE" in sql
    assert "transcription_source" in sql
    assert "ON CONFLICT" in sql
    assert "RETURNING id" in sql
    assert "parameterized content" not in sql
    assert params["deferred_source"] == DEFERRED_TRANSCRIPTION_SOURCE
    assert stored is True


@pytest.mark.asyncio
async def test_live_writer_reports_deferred_final_won_serialization():
    from meeting_api.collector.db_writer import (
        create_transcription_object,
        store_transcription_unless_deferred_final,
    )

    transcription = create_transcription_object(
        meeting_id=1,
        start=0.0,
        end=1.0,
        text="late live segment",
        language="en",
        session_uid="sess-1",
        mapped_speaker_name="Speaker",
        segment_id="seg-1",
    )
    db = AsyncMock()
    blocked_result = MagicMock()
    blocked_result.first.return_value = None
    db.execute = AsyncMock(return_value=blocked_result)

    stored = await store_transcription_unless_deferred_final(db, transcription)

    assert stored is False


def test_quarantine_script_fails_before_source_deletion():
    from meeting_api.collector.db_writer import _COMPARE_AND_QUARANTINE_SCRIPT

    script = _COMPARE_AND_QUARANTINE_SCRIPT
    assert script.count('redis.call("TYPE", key)') == 1
    assert 'index_type ~= "none" and index_type ~= "set"' in script
    assert 'quarantine_type ~= "none" and quarantine_type ~= "hash"' in script
    assert script.index('redis.call("SADD", KEYS[3], ARGV[1])') < script.rindex(
        'redis.call("HDEL", KEYS[1], matching_fields[index])'
    )


@pytest.mark.asyncio
async def test_quarantine_eval_error_has_no_fallback_delete():
    from redis.exceptions import ResponseError

    from meeting_api.collector.db_writer import quarantine_blocked_live_segments

    redis_c = AsyncMock()
    redis_c.eval = AsyncMock(side_effect=ResponseError("wrong type"))
    redis_c.hdel = AsyncMock()

    with pytest.raises(ResponseError):
        await quarantine_blocked_live_segments(
            redis_c,
            42,
            {"segment": "serialized-snapshot"},
        )

    redis_c.hdel.assert_not_awaited()


@pytest.fixture
def mock_redis():
    """Mock Redis client for db_writer tests."""
    r = AsyncMock()
    r.smembers = AsyncMock(return_value=set())
    r.srem = AsyncMock()
    r.hgetall = AsyncMock(return_value={})
    r.hdel = AsyncMock()
    r.eval = AsyncMock(return_value=1)
    r.pipeline = MagicMock()
    return r


@pytest.mark.asyncio
class TestProcessRedisToPostgres:
    async def test_no_active_meetings_does_nothing(self, mock_redis):
        from meeting_api.collector.db_writer import process_redis_to_postgres
        import asyncio

        mock_redis.smembers = AsyncMock(return_value=set())

        with patch("meeting_api.collector.db_writer.BACKGROUND_TASK_INTERVAL", 0):
            task = asyncio.create_task(process_redis_to_postgres(mock_redis))
            await asyncio.sleep(0.15)
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        mock_redis.smembers.assert_called()

    async def test_empty_segments_removes_from_active(self, mock_redis):
        from meeting_api.collector.db_writer import process_redis_to_postgres
        import asyncio

        mock_redis.smembers = AsyncMock(return_value={"42"})
        mock_redis.hgetall = AsyncMock(return_value={})

        with patch("meeting_api.collector.db_writer.BACKGROUND_TASK_INTERVAL", 0):
            with patch("meeting_api.collector.db_writer.async_session_local") as mock_session_ctx:
                mock_db = AsyncMock()
                mock_session_ctx.return_value.__aenter__ = AsyncMock(return_value=mock_db)
                mock_session_ctx.return_value.__aexit__ = AsyncMock(return_value=False)

                task = asyncio.create_task(process_redis_to_postgres(mock_redis))
                await asyncio.sleep(0.15)
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass

        mock_redis.srem.assert_called_with("active_meetings", "42")

    async def test_immutable_segments_written_to_db(self, mock_redis):
        from meeting_api.collector.db_writer import process_redis_to_postgres
        import asyncio

        old_time = (datetime.now(timezone.utc) - timedelta(seconds=120)).isoformat()
        segment_data = {
            "text": "Hello", "start_time": 0.0, "end_time": 5.0,
            "language": "en", "updated_at": old_time,
            "session_uid": "sess-1", "speaker": "Alice", "segment_id": "seg-1"
        }
        mock_redis.smembers = AsyncMock(return_value={"1"})
        mock_redis.hgetall = AsyncMock(return_value={"seg-1": json.dumps(segment_data)})

        with patch("meeting_api.collector.db_writer.BACKGROUND_TASK_INTERVAL", 0):
            with patch("meeting_api.collector.db_writer.IMMUTABILITY_THRESHOLD", 30):
                with patch("meeting_api.collector.db_writer.async_session_local") as mock_session_ctx:
                    mock_db = AsyncMock()
                    insert_result = MagicMock()
                    insert_result.first.return_value = (1,)
                    mock_db.execute = AsyncMock(return_value=insert_result)
                    mock_db.commit = AsyncMock()
                    mock_session_ctx.return_value.__aenter__ = AsyncMock(return_value=mock_db)
                    mock_session_ctx.return_value.__aexit__ = AsyncMock(return_value=False)

                    task = asyncio.create_task(process_redis_to_postgres(mock_redis))
                    await asyncio.sleep(0.15)
                    task.cancel()
                    try:
                        await task
                    except asyncio.CancelledError:
                        pass

        mock_db.commit.assert_called()

    async def test_live_wins_and_source_is_acknowledged_after_commit(self, mock_redis):
        from meeting_api.collector.db_writer import process_redis_to_postgres
        import asyncio

        old_time = (datetime.now(timezone.utc) - timedelta(seconds=120)).isoformat()
        serialized = json.dumps(
            {
                "text": "live winner",
                "start_time": 0.0,
                "end_time": 1.0,
                "language": "en",
                "updated_at": old_time,
                "session_uid": "sess-1",
                "speaker": "Alice",
                "segment_id": "seg-live",
            }
        )
        mock_redis.smembers = AsyncMock(return_value={"1"})
        mock_redis.hgetall = AsyncMock(return_value={"seg-live": serialized})
        acknowledged = asyncio.Event()

        async def acknowledge(*_args):
            acknowledged.set()
            return 1

        mock_redis.eval = AsyncMock(side_effect=acknowledge)

        with patch("meeting_api.collector.db_writer.BACKGROUND_TASK_INTERVAL", 0):
            with patch(
                "meeting_api.collector.db_writer.store_transcription_unless_deferred_final",
                new_callable=AsyncMock,
                return_value=True,
            ):
                with patch(
                    "meeting_api.collector.db_writer.async_session_local"
                ) as mock_session_ctx:
                    mock_db = AsyncMock()
                    mock_session_ctx.return_value.__aenter__ = AsyncMock(
                        return_value=mock_db
                    )
                    mock_session_ctx.return_value.__aexit__ = AsyncMock(
                        return_value=False
                    )
                    task = asyncio.create_task(process_redis_to_postgres(mock_redis))
                    await asyncio.wait_for(acknowledged.wait(), timeout=1)
                    task.cancel()
                    await task

        mock_db.commit.assert_awaited()
        script, key_count, source_key, field, snapshot = (
            mock_redis.eval.await_args.args
        )
        assert key_count == 1
        assert source_key == "meeting:1:segments"
        assert field == "seg-live"
        assert snapshot == serialized
        assert 'redis.call("HGET", KEYS[1], field) == snapshot' in script
        assert 'redis.call("HDEL", KEYS[1], field)' in script
        mock_redis.hdel.assert_not_awaited()
        mock_redis.pipeline.assert_not_called()

    async def test_deferred_wins_and_exact_live_payload_moves_to_quarantine(
        self, mock_redis
    ):
        from meeting_api.collector.db_writer import (
            DEFERRED_LIVE_QUARANTINE_INDEX,
            process_redis_to_postgres,
        )
        import asyncio

        old_time = (datetime.now(timezone.utc) - timedelta(seconds=120)).isoformat()
        serialized = json.dumps(
            {
                "text": "preserve exactly",
                "start_time": 0.0,
                "end_time": 1.0,
                "language": "en",
                "updated_at": old_time,
                "session_uid": "sess-1",
                "speaker": "Alice",
                "segment_id": "seg-late",
            },
            separators=(",", ":"),
        )
        mock_redis.smembers = AsyncMock(return_value={"1"})
        mock_redis.hgetall = AsyncMock(return_value={"seg-late": serialized})
        moved = asyncio.Event()

        async def execute_move(*_args):
            moved.set()
            return 1

        mock_redis.eval = AsyncMock(side_effect=execute_move)

        with patch("meeting_api.collector.db_writer.BACKGROUND_TASK_INTERVAL", 0):
            with patch(
                "meeting_api.collector.db_writer.store_transcription_unless_deferred_final",
                new_callable=AsyncMock,
                return_value=False,
            ):
                with patch(
                    "meeting_api.collector.db_writer.async_session_local"
                ) as mock_session_ctx:
                    mock_db = AsyncMock()
                    mock_session_ctx.return_value.__aenter__ = AsyncMock(
                        return_value=mock_db
                    )
                    mock_session_ctx.return_value.__aexit__ = AsyncMock(
                        return_value=False
                    )
                    task = asyncio.create_task(process_redis_to_postgres(mock_redis))
                    await asyncio.wait_for(moved.wait(), timeout=1)
                    task.cancel()
                    await task

        mock_db.commit.assert_awaited()
        args = mock_redis.eval.await_args.args
        script = args[0]
        assert args[1:6] == (
            3,
            "meeting:1:segments",
            "meeting:1:deferred-live-quarantine",
            DEFERRED_LIVE_QUARANTINE_INDEX,
            "1",
        )
        assert args[6:] == ("seg-late", serialized)
        assert 'redis.call("HGET", KEYS[1], field) == snapshot' in script
        assert (
            'redis.call("HSET", KEYS[2], matching_fields[index], '
            'matching_values[index])'
        ) in script
        assert 'redis.call("HDEL", KEYS[1], matching_fields[index])' in script
        assert 'redis.call("SADD", KEYS[3], ARGV[1])' in script
        mock_redis.pipeline.assert_not_called()
        mock_redis.hdel.assert_not_awaited()

    async def test_empty_text_segment_quarantined_not_discarded(self, mock_redis):
        from meeting_api.collector.db_writer import (
            COLLECTOR_INVALID_QUARANTINE_INDEX,
            process_redis_to_postgres,
        )
        import asyncio

        old_time = (datetime.now(timezone.utc) - timedelta(seconds=120)).isoformat()
        segment_data = {
            "text": "   ", "start_time": 0.0, "end_time": 1.0,
            "language": "en", "updated_at": old_time,
            "session_uid": "sess-1", "speaker": "Alice", "segment_id": "seg-empty"
        }
        mock_redis.smembers = AsyncMock(return_value={"1"})
        serialized = json.dumps(segment_data)
        mock_redis.hgetall = AsyncMock(return_value={"seg-empty": serialized})
        quarantined = asyncio.Event()

        async def preserve(*_args):
            quarantined.set()
            return 1

        mock_redis.eval = AsyncMock(side_effect=preserve)

        with patch("meeting_api.collector.db_writer.BACKGROUND_TASK_INTERVAL", 0):
            with patch("meeting_api.collector.db_writer.IMMUTABILITY_THRESHOLD", 30):
                with patch("meeting_api.collector.db_writer.async_session_local") as mock_session_ctx:
                    mock_db = AsyncMock()
                    mock_db.execute = AsyncMock()
                    mock_db.commit = AsyncMock()
                    mock_session_ctx.return_value.__aenter__ = AsyncMock(return_value=mock_db)
                    mock_session_ctx.return_value.__aexit__ = AsyncMock(return_value=False)

                    task = asyncio.create_task(process_redis_to_postgres(mock_redis))
                    await asyncio.wait_for(quarantined.wait(), timeout=1)
                    task.cancel()
                    await task

        mock_db.commit.assert_not_called()
        args = mock_redis.eval.await_args.args
        assert args[2:6] == (
            "meeting:1:segments",
            "meeting:1:collector-invalid-quarantine",
            COLLECTOR_INVALID_QUARANTINE_INDEX,
            "1",
        )
        assert args[6:] == ("seg-empty", serialized)
        mock_redis.hdel.assert_not_awaited()

    async def test_malformed_segment_json_is_preserved_in_quarantine(self, mock_redis):
        from meeting_api.collector.db_writer import (
            COLLECTOR_INVALID_QUARANTINE_INDEX,
            process_redis_to_postgres,
        )
        import asyncio

        mock_redis.smembers = AsyncMock(return_value={"1"})
        mock_redis.hgetall = AsyncMock(return_value={"bad-seg": "not{valid json"})
        quarantined = asyncio.Event()

        async def preserve(*_args):
            quarantined.set()
            return 1

        mock_redis.eval = AsyncMock(side_effect=preserve)

        with patch("meeting_api.collector.db_writer.BACKGROUND_TASK_INTERVAL", 0):
            with patch("meeting_api.collector.db_writer.async_session_local") as mock_session_ctx:
                mock_db = AsyncMock()
                mock_db.commit = AsyncMock()
                mock_session_ctx.return_value.__aenter__ = AsyncMock(return_value=mock_db)
                mock_session_ctx.return_value.__aexit__ = AsyncMock(return_value=False)

                task = asyncio.create_task(process_redis_to_postgres(mock_redis))
                await asyncio.wait_for(quarantined.wait(), timeout=1)
                task.cancel()
                await task

        args = mock_redis.eval.await_args.args
        assert args[2:6] == (
            "meeting:1:segments",
            "meeting:1:collector-invalid-quarantine",
            COLLECTOR_INVALID_QUARANTINE_INDEX,
            "1",
        )
        assert args[6:] == ("bad-seg", "not{valid json")
        mock_redis.hdel.assert_not_awaited()

    async def test_inverted_timestamps_corrected(self, mock_redis):
        from meeting_api.collector.db_writer import create_transcription_object

        t = create_transcription_object(
            meeting_id=1, start=5.0, end=0.0,
            text="test", language=None, session_uid=None, mapped_speaker_name=None
        )
        assert t.start_time == 5.0
        assert t.end_time == 0.0
