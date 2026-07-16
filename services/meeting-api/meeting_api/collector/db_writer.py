import asyncio
import json
import logging
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional, Set

import redis  # For redis.exceptions
import redis.asyncio as aioredis
from sqlalchemy import text as sql_text

from ..database import async_session_local
from ..models import DEFERRED_TRANSCRIPTION_SOURCE, Transcription
from .config import BACKGROUND_TASK_INTERVAL, IMMUTABILITY_THRESHOLD

logger = logging.getLogger(__name__)

DEFERRED_LIVE_QUARANTINE_INDEX = "deferred_live_transcript_quarantine_meetings"


@dataclass(frozen=True)
class PendingLiveTranscription:
    transcription: Transcription
    redis_key: Any
    serialized_payload: Any


def create_transcription_object(
    meeting_id: int,
    start: float,
    end: float,
    text: str,
    language: Optional[str],
    session_uid: Optional[str],
    mapped_speaker_name: Optional[str],
    segment_id: Optional[str] = None,
) -> Transcription:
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
        created_at=datetime.now(timezone.utc).replace(tzinfo=None),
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


async def quarantine_blocked_live_segments(
    redis_c: aioredis.Redis,
    meeting_id: int,
    segments: Dict[Any, Any],
) -> None:
    """Atomically move deferred-blocked live payloads out of the visible hash.

    The exact serialized Redis values are retained without a TTL.  The
    quarantine hash is intentionally outside every user-visible transcript
    reader, while the durable index gives operators a bounded discovery path.
    HSET and HDEL share one Redis transaction: a failed move leaves the source
    segment untouched for the collector's next pass.
    """
    if not segments:
        return
    source_key = f"meeting:{meeting_id}:segments"
    quarantine_key = f"meeting:{meeting_id}:deferred-live-quarantine"
    pipeline = redis_c.pipeline(transaction=True)
    pipeline.hset(quarantine_key, mapping=segments)
    pipeline.sadd(DEFERRED_LIVE_QUARANTINE_INDEX, str(meeting_id))
    pipeline.hdel(source_key, *segments.keys())
    await pipeline.execute()


async def process_redis_to_postgres(
    redis_c: aioredis.Redis, local_transcription_filter=None
):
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
            segments_to_delete: Dict[int, Set[str]] = {}

            async with async_session_local() as db:
                for meeting_id_str in meeting_ids_raw:
                    try:
                        meeting_id = int(meeting_id_str)
                        hash_key = f"meeting:{meeting_id}:segments"
                        redis_segments = await redis_c.hgetall(hash_key)

                        if not redis_segments:
                            await redis_c.srem("active_meetings", meeting_id_str)
                            continue

                        immutability_time = datetime.now(timezone.utc) - timedelta(
                            seconds=IMMUTABILITY_THRESHOLD
                        )

                        for seg_key, segment_json in redis_segments.items():
                            try:
                                segment_data = json.loads(segment_json)

                                if "updated_at" not in segment_data:
                                    continue

                                updated_at_str = segment_data["updated_at"]
                                if updated_at_str.endswith("Z"):
                                    updated_at_str = updated_at_str[:-1] + "+00:00"
                                segment_updated_at = datetime.fromisoformat(
                                    updated_at_str
                                )
                                if segment_updated_at.tzinfo is None:
                                    segment_updated_at = segment_updated_at.replace(
                                        tzinfo=timezone.utc
                                    )

                                if segment_updated_at < immutability_time:
                                    start = float(segment_data.get("start_time", 0))
                                    end = float(segment_data.get("end_time", 0))
                                    if end < start:
                                        start, end = end, start

                                    text = segment_data.get("text", "")
                                    if not text.strip():
                                        segments_to_delete.setdefault(
                                            meeting_id, set()
                                        ).add(seg_key)
                                        continue

                                    batch_to_store.append(
                                        PendingLiveTranscription(
                                            transcription=create_transcription_object(
                                                meeting_id=meeting_id,
                                                start=start,
                                                end=end,
                                                text=text,
                                                language=segment_data.get("language"),
                                                session_uid=segment_data.get(
                                                    "session_uid"
                                                ),
                                                mapped_speaker_name=segment_data.get(
                                                    "speaker"
                                                ),
                                                segment_id=segment_data.get(
                                                    "segment_id"
                                                ),
                                            ),
                                            redis_key=seg_key,
                                            serialized_payload=segment_json,
                                        )
                                    )
                            except (
                                json.JSONDecodeError,
                                KeyError,
                                ValueError,
                                TypeError,
                            ) as e:
                                logger.error(
                                    f"Error processing segment {seg_key} for meeting {meeting_id}: {e}"
                                )
                                segments_to_delete.setdefault(meeting_id, set()).add(
                                    seg_key
                                )
                    except Exception as e:
                        logger.error(
                            f"Error processing meeting {meeting_id_str}: {e}",
                            exc_info=True,
                        )

                if batch_to_store:
                    stored_segments: Dict[int, Set[str]] = {}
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
                                    pending.transcription.meeting_id, set()
                                ).add(pending.redis_key)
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
                        for meeting_id, seg_keys in stored_segments.items():
                            segments_to_delete.setdefault(meeting_id, set()).update(
                                seg_keys
                            )
                        for meeting_id, segments in blocked_segments.items():
                            await quarantine_blocked_live_segments(
                                redis_c, meeting_id, segments
                            )

                for meeting_id, seg_keys in segments_to_delete.items():
                    if seg_keys:
                        hash_key = f"meeting:{meeting_id}:segments"
                        await redis_c.hdel(hash_key, *seg_keys)

        except asyncio.CancelledError:
            logger.info("Redis-to-PostgreSQL processor task cancelled")
            break
        except redis.exceptions.ConnectionError as e:
            logger.error(f"Redis connection error: {e}. Retrying...", exc_info=True)
            await asyncio.sleep(5)
        except Exception as e:
            logger.error(f"Unhandled error in Redis-to-PG: {e}", exc_info=True)
            await asyncio.sleep(BACKGROUND_TASK_INTERVAL)
