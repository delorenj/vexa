import logging
import json
import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional

import redis # For redis.exceptions
import redis.asyncio as aioredis
from sqlalchemy import text as sql_text

from ..database import async_session_local
from ..models import DEFERRED_TRANSCRIPTION_SOURCE, Transcription
from .config import BACKGROUND_TASK_INTERVAL, IMMUTABILITY_THRESHOLD

logger = logging.getLogger(__name__)

DEFERRED_LIVE_QUARANTINE_INDEX = "deferred_live_transcript_quarantine_meetings"
COLLECTOR_INVALID_QUARANTINE_INDEX = "collector_invalid_transcript_quarantine_meetings"

_COMPARE_AND_DELETE_SCRIPT = r"""
local removed = 0
for index = 1, #ARGV, 2 do
    local field = ARGV[index]
    local snapshot = ARGV[index + 1]
    if redis.call("HGET", KEYS[1], field) == snapshot then
        removed = removed + redis.call("HDEL", KEYS[1], field)
    end
end
return removed
"""

_COMPARE_AND_QUARANTINE_SCRIPT = r"""
local function key_type(key)
    local result = redis.call("TYPE", key)
    if type(result) == "table" then
        return result["ok"]
    end
    return result
end

local source_type = key_type(KEYS[1])
local quarantine_type = key_type(KEYS[2])
local index_type = key_type(KEYS[3])
if source_type ~= "none" and source_type ~= "hash" then
    return redis.error_reply("collector source key has incompatible type")
end
if quarantine_type ~= "none" and quarantine_type ~= "hash" then
    return redis.error_reply("collector quarantine key has incompatible type")
end
if index_type ~= "none" and index_type ~= "set" then
    return redis.error_reply("collector quarantine index has incompatible type")
end

local matching_fields = {}
local matching_values = {}
for index = 2, #ARGV, 2 do
    local field = ARGV[index]
    local snapshot = ARGV[index + 1]
    if redis.call("HGET", KEYS[1], field) == snapshot then
        table.insert(matching_fields, field)
        table.insert(matching_values, snapshot)
    end
end
if #matching_fields == 0 then
    return 0
end

-- Redis script errors do not roll back prior writes. Preserve the source until
-- every discovery write has succeeded, then delete the exact matching fields.
for index = 1, #matching_fields do
    redis.call("HSET", KEYS[2], matching_fields[index], matching_values[index])
end
redis.call("SADD", KEYS[3], ARGV[1])
for index = 1, #matching_fields do
    redis.call("HDEL", KEYS[1], matching_fields[index])
end
return #matching_fields
"""


@dataclass(frozen=True)
class PendingLiveTranscription:
    transcription: Transcription
    redis_key: Any
    serialized_payload: Any


def create_transcription_object(meeting_id: int, start: float, end: float, text: str, language: Optional[str], session_uid: Optional[str], mapped_speaker_name: Optional[str], segment_id: Optional[str] = None) -> Transcription:
    """Creates a Transcription ORM object without adding/committing."""
    return Transcription(
        meeting_id=meeting_id,
        start_time=start,
        end_time=end,
        text=text,
        speaker=mapped_speaker_name,
        language=language,
        session_uid=session_uid,
        segment_id=segment_id,
        created_at=datetime.utcnow()
    )


async def store_transcription_unless_deferred_final(
    db, transcription: Transcription
) -> bool:
    """Atomically exclude late live rows after a deferred-final commit.

    ``FOR UPDATE`` makes the source decision serialize with the deferred
    writer's final parent-row lock.  If live wins, deferred observes the row
    and skips its batch.  If deferred wins, this conditional insert sees the
    durable source marker and inserts nothing.
    """
    params = {
        "mid": transcription.meeting_id,
        "start": transcription.start_time,
        "end": transcription.end_time,
        "text": transcription.text,
        "speaker": transcription.speaker,
        "lang": transcription.language,
        "uid": transcription.session_uid,
        "segid": transcription.segment_id,
        "created": transcription.created_at,
        "deferred_source": DEFERRED_TRANSCRIPTION_SOURCE,
    }
    if transcription.segment_id:
        statement = sql_text("""
            INSERT INTO transcriptions (
                meeting_id, start_time, end_time, text, speaker, language,
                session_uid, segment_id, created_at
            )
            SELECT
                :mid, :start, :end, :text, :speaker, :lang,
                :uid, :segid, :created
            FROM (
                SELECT id
                FROM meetings
                WHERE id = :mid
                  AND COALESCE(data->>'transcription_source', '') <> :deferred_source
                FOR UPDATE
            ) AS live_write_allowed
            ON CONFLICT (meeting_id, segment_id) WHERE segment_id IS NOT NULL
            DO UPDATE SET
                text = :text,
                speaker = :speaker,
                end_time = :end,
                created_at = :created
            RETURNING id
        """)
    else:
        statement = sql_text("""
            INSERT INTO transcriptions (
                meeting_id, start_time, end_time, text, speaker, language,
                session_uid, segment_id, created_at
            )
            SELECT
                :mid, :start, :end, :text, :speaker, :lang,
                :uid, NULL, :created
            FROM (
                SELECT id
                FROM meetings
                WHERE id = :mid
                  AND COALESCE(data->>'transcription_source', '') <> :deferred_source
                FOR UPDATE
            ) AS live_write_allowed
            RETURNING id
        """)
    result = await db.execute(statement, params)
    return result.first() is not None


def _flatten_segment_snapshots(segments: Dict[Any, Any]) -> list[Any]:
    flattened: list[Any] = []
    for field, snapshot in segments.items():
        flattened.extend((field, snapshot))
    return flattened


async def delete_stored_segments_if_unchanged(
    redis_c: aioredis.Redis,
    meeting_id: int,
    segments: Dict[Any, Any],
) -> int:
    """Acknowledge only the exact Redis values proven durable in Postgres."""
    if not segments:
        return 0
    source_key = f"meeting:{meeting_id}:segments"
    removed = await redis_c.eval(
        _COMPARE_AND_DELETE_SCRIPT,
        1,
        source_key,
        *_flatten_segment_snapshots(segments),
    )
    return int(removed or 0)


async def _quarantine_segments_if_unchanged(
    redis_c: aioredis.Redis,
    meeting_id: int,
    segments: Dict[Any, Any],
    *,
    quarantine_suffix: str,
    quarantine_index: str,
) -> int:
    """Atomically preserve and hide only values matching the read snapshot.

    The exact serialized Redis values are retained without a TTL.  The
    quarantine hash is intentionally outside every user-visible transcript
    reader, while the durable index gives operators a bounded discovery path.
    The Lua compare closes the HGETALL-to-HDEL race: if a producer updated a
    field after this collector read it, the newer value remains visible for
    the next pass. Key types are checked before any write, and source deletion
    happens only after the quarantine and its discovery index are durable.
    """
    if not segments:
        return 0
    source_key = f"meeting:{meeting_id}:segments"
    quarantine_key = f"meeting:{meeting_id}:{quarantine_suffix}"
    moved = await redis_c.eval(
        _COMPARE_AND_QUARANTINE_SCRIPT,
        3,
        source_key,
        quarantine_key,
        quarantine_index,
        str(meeting_id),
        *_flatten_segment_snapshots(segments),
    )
    return int(moved or 0)


async def quarantine_blocked_live_segments(
    redis_c: aioredis.Redis,
    meeting_id: int,
    segments: Dict[Any, Any],
) -> int:
    """Preserve late-live values excluded by a deferred-final commit."""
    return await _quarantine_segments_if_unchanged(
        redis_c,
        meeting_id,
        segments,
        quarantine_suffix="deferred-live-quarantine",
        quarantine_index=DEFERRED_LIVE_QUARANTINE_INDEX,
    )


async def quarantine_invalid_segments(
    redis_c: aioredis.Redis,
    meeting_id: int,
    segments: Dict[Any, Any],
) -> int:
    """Preserve malformed/empty immutable values for operator inspection."""
    return await _quarantine_segments_if_unchanged(
        redis_c,
        meeting_id,
        segments,
        quarantine_suffix="collector-invalid-quarantine",
        quarantine_index=COLLECTOR_INVALID_QUARANTINE_INDEX,
    )


async def process_redis_to_postgres(redis_c: aioredis.Redis, local_transcription_filter=None):
    """
    Background task: move immutable segments from Redis Hash to Postgres.
    No dedup — segment_id uniqueness handles it via UPSERT.
    """
    logger.info("Background Redis-to-PostgreSQL processor started")

    while True:
        try:
            await asyncio.sleep(BACKGROUND_TASK_INTERVAL)

            meeting_ids_raw = await redis_c.smembers("active_meetings")
            if not meeting_ids_raw:
                continue

            batch_to_store: list[PendingLiveTranscription] = []
            invalid_segments: Dict[int, Dict[Any, Any]] = {}

            async with async_session_local() as db:
                for meeting_id_str in meeting_ids_raw:
                    try:
                        meeting_id = int(meeting_id_str)
                        hash_key = f"meeting:{meeting_id}:segments"
                        redis_segments = await redis_c.hgetall(hash_key)

                        if not redis_segments:
                            await redis_c.srem("active_meetings", meeting_id_str)
                            continue

                        immutability_time = datetime.now(timezone.utc) - timedelta(seconds=IMMUTABILITY_THRESHOLD)

                        for seg_key, segment_json in redis_segments.items():
                            try:
                                segment_data = json.loads(segment_json)

                                if 'updated_at' not in segment_data:
                                    continue

                                updated_at_str = segment_data['updated_at']
                                if updated_at_str.endswith('Z'):
                                    updated_at_str = updated_at_str[:-1] + '+00:00'
                                segment_updated_at = datetime.fromisoformat(updated_at_str)
                                if segment_updated_at.tzinfo is None:
                                    segment_updated_at = segment_updated_at.replace(tzinfo=timezone.utc)

                                if segment_updated_at < immutability_time:
                                    start = float(segment_data.get("start_time", 0))
                                    end = float(segment_data.get("end_time", 0))
                                    if end < start:
                                        start, end = end, start

                                    text = segment_data.get('text', '')
                                    if not text.strip():
                                        invalid_segments.setdefault(meeting_id, {})[
                                            seg_key
                                        ] = segment_json
                                        continue

                                    batch_to_store.append(
                                        PendingLiveTranscription(
                                            transcription=create_transcription_object(
                                                meeting_id=meeting_id,
                                                start=start,
                                                end=end,
                                                text=text,
                                                language=segment_data.get('language'),
                                                session_uid=segment_data.get('session_uid'),
                                                mapped_speaker_name=segment_data.get('speaker'),
                                                segment_id=segment_data.get('segment_id'),
                                            ),
                                            redis_key=seg_key,
                                            serialized_payload=segment_json,
                                        )
                                    )
                            except (json.JSONDecodeError, KeyError, ValueError, TypeError) as e:
                                logger.error(f"Error processing segment {seg_key} for meeting {meeting_id}: {e}")
                                invalid_segments.setdefault(meeting_id, {})[
                                    seg_key
                                ] = segment_json
                    except Exception as e:
                        logger.error(f"Error processing meeting {meeting_id_str}: {e}", exc_info=True)

                if batch_to_store:
                    stored_segments: Dict[int, Dict[Any, Any]] = {}
                    blocked_segments: Dict[int, Dict[Any, Any]] = {}
                    committed = False
                    try:
                        # A fixed meeting order prevents multi-writer deadlocks
                        # while each conditional insert locks its parent row.
                        for pending in sorted(
                            batch_to_store,
                            key=lambda item: (
                                item.transcription.meeting_id,
                                item.transcription.segment_id or "",
                                item.transcription.start_time,
                            ),
                        ):
                            stored = await store_transcription_unless_deferred_final(
                                db, pending.transcription
                            )
                            if stored:
                                stored_segments.setdefault(
                                    pending.transcription.meeting_id, {}
                                )[
                                    pending.redis_key
                                ] = pending.serialized_payload
                            else:
                                blocked_segments.setdefault(
                                    pending.transcription.meeting_id, {}
                                )[pending.redis_key] = pending.serialized_payload
                        await db.commit()
                        committed = True
                        logger.info(
                            "Collector batch committed: candidates=%s stored=%s "
                            "deferred_quarantined=%s",
                            len(batch_to_store),
                            sum(len(items) for items in stored_segments.values()),
                            sum(len(items) for items in blocked_segments.values()),
                        )
                    except Exception as e:
                        logger.error(
                            "Error committing transcript batch to PostgreSQL: error_type=%s",
                            type(e).__name__,
                        )
                        await db.rollback()

                    if committed:
                        for meeting_id, segments in stored_segments.items():
                            await delete_stored_segments_if_unchanged(
                                redis_c, meeting_id, segments
                            )
                        for meeting_id, segments in blocked_segments.items():
                            await quarantine_blocked_live_segments(
                                redis_c, meeting_id, segments
                            )

                for meeting_id, segments in invalid_segments.items():
                    await quarantine_invalid_segments(redis_c, meeting_id, segments)

        except asyncio.CancelledError:
            logger.info("Redis-to-PostgreSQL processor task cancelled")
            break
        except redis.exceptions.ConnectionError as e:
            logger.error(f"Redis connection error: {e}. Retrying...", exc_info=True)
            await asyncio.sleep(5)
        except Exception as e:
            logger.error(f"Unhandled error in Redis-to-PG: {e}", exc_info=True)
            await asyncio.sleep(BACKGROUND_TASK_INTERVAL)
