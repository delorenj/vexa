import logging
import json
import os
import hmac
import base64
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Dict, Any, Optional

import redis # For redis.exceptions
import redis.asyncio as aioredis # For type hinting redis_client
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ..database import async_session_local
from ..models import Meeting, MeetingSession
from .canary import COLLECTOR_CANARY_TYPE, process_collector_canary
from .config import REDIS_SEGMENT_TTL, REDIS_SPEAKER_EVENT_KEY_PREFIX, REDIS_SPEAKER_EVENT_TTL

logger = logging.getLogger(__name__)

def _b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")

def _b64url_decode(data: str) -> bytes:
    padding = '=' * (-len(data) % 4)
    return base64.urlsafe_b64decode(data + padding)


def _meeting_id(value: Any) -> Optional[int]:
    if isinstance(value, bool):
        return None
    try:
        normalized = int(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if normalized <= 0 or str(normalized) != str(value):
        return None
    return normalized


@dataclass(frozen=True)
class MeetingTokenValidation:
    """Cryptographic/immutable-claim validity plus separate freshness state."""

    claims: dict[str, Any]
    expired: bool


def validate_meeting_token(token: str) -> Optional[MeetingTokenValidation]:
    """Validate an HS256 MeetingToken without rejecting it solely for age."""

    try:
        if not token:
            return None
        secret = os.environ.get("ADMIN_TOKEN") or os.environ.get("ADMIN_API_TOKEN")
        if not secret:
            logger.error("ADMIN_TOKEN not set; cannot verify MeetingToken")
            return None
        parts = token.split('.')
        if len(parts) != 3:
            return None
        header_b64, payload_b64, signature_b64 = parts
        header_json = _b64url_decode(header_b64)
        payload_json = _b64url_decode(payload_b64)
        header = json.loads(header_json)
        payload = json.loads(payload_json)
        if not isinstance(header, dict) or not isinstance(payload, dict):
            return None
        if header.get('alg') != 'HS256' or header.get('typ') != 'JWT':
            return None
        signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
        expected_sig = hmac.new(secret.encode("utf-8"), signing_input, digestmod='sha256').digest()
        expected_b64 = _b64url_encode(expected_sig)
        if not hmac.compare_digest(expected_b64, signature_b64):
            return None
        if (
            payload.get('aud') != 'transcription-collector'
            or payload.get('iss') != 'meeting-api'
        ):
            return None
        if payload.get('scope') != 'transcribe:write':
            return None
        if _meeting_id(payload.get('meeting_id')) is None:
            return None
        expires_at = payload.get('exp')
        if isinstance(expires_at, bool) or not isinstance(expires_at, int):
            return None
        now = int(datetime.now(timezone.utc).timestamp())
        return MeetingTokenValidation(
            claims=dict(payload),
            expired=expires_at <= now,
        )
    except Exception as e:
        logger.warning(f"MeetingToken verification failed: {e}")
        return None


def verify_meeting_token(token: str) -> Optional[dict[str, Any]]:
    """Validate a MeetingToken at a freshness-enforcing external boundary."""

    validation = validate_meeting_token(token)
    if validation is None or validation.expired:
        return None
    return validation.claims

async def process_session_start_event(message_id: str, stream_data: Dict[str, Any], db: AsyncSession, user: None, meeting: Meeting, redis_c: aioredis.Redis) -> bool:
    """Processes a session_start event.

    Updates the MeetingSession database record with the accurate start time.
    Caches session start time in Redis for fast absolute timestamp computation.

    Returns True if processing is considered complete (can be ACKed),
    False if a potentially recoverable error occurred (should not be ACKed).
    """
    try:
        # 1. Validate required fields for session_start
        required_fields = ["uid", "start_timestamp"]
        if not all(field in stream_data for field in required_fields):
            logger.warning(f"Session start message {message_id} missing required fields for session processing. Skipping. Required: {required_fields}")
            return True  # Handled error, OK to ACK

        # 2. Parse the start timestamp
        start_timestamp_str = stream_data['start_timestamp']
        try:
            if start_timestamp_str.endswith('Z'):
                start_timestamp_str = start_timestamp_str[:-1]
            start_timestamp = datetime.fromisoformat(start_timestamp_str).replace(tzinfo=timezone.utc)
        except ValueError as e:
            logger.warning(f"Invalid timestamp format in session_start message {message_id}: {e}. Data: {start_timestamp_str}")
            return True  # Bad data, OK to ACK

        # 3. Update the meeting's session start time
        session_uid = stream_data['uid']
        stmt_session = select(MeetingSession).where(
            MeetingSession.meeting_id == meeting.id,
            MeetingSession.session_uid == session_uid
        )
        result_session = await db.execute(stmt_session)
        meeting_session = result_session.scalars().first()

        if meeting_session:
            meeting_session.session_start_time = start_timestamp
            logger.info(f"Updated start time for existing session {session_uid}, meeting_id {meeting.id} to {start_timestamp}")
        else:
            meeting_session = MeetingSession(
                meeting_id=meeting.id,
                session_uid=session_uid,
                session_start_time=start_timestamp
            )
            db.add(meeting_session)
            logger.info(f"Created new session {session_uid} for meeting_id {meeting.id} with start time {start_timestamp}")

        await db.commit()

        # 4. Cache session start time in Redis for fast lookup during transcription
        try:
            session_start_cache_key = f"meeting_session:{session_uid}:start"
            await redis_c.set(session_start_cache_key, start_timestamp.isoformat(), ex=7200)  # 2 hour TTL
            logger.info(f"Cached session start time in Redis: {session_start_cache_key}")
        except Exception as redis_err:
            logger.warning(f"Failed to cache session start time in Redis for session {session_uid}: {redis_err}")

        logger.info(f"Successfully processed session_start event for meeting {meeting.id}, session {session_uid}")
        return True

    except Exception as e:
        logger.error(f"Error processing session_start_event for message {message_id}, meeting {meeting.id if meeting else 'Unknown'}: {e}", exc_info=True)
        try:
            await db.rollback() # Rollback on error
        except Exception as rb_err:
            logger.error(f"Failed to rollback after error in process_session_start_event: {rb_err}", exc_info=True)
        return False # Unexpected error, DO NOT ACK

async def process_stream_message(message_id: str, message_data: Dict[str, Any], redis_c: aioredis.Redis) -> bool:
    """Processes a single message payload from the Redis stream.
    Returns True if processing is considered complete (can be ACKed),
    False if a potentially recoverable error occurred (should not be ACKed).
    """
    payload_json = ""
    try:
        if 'payload' not in message_data:
            logger.warning("Stream message missing 'payload' field. Skipping.")
            return True

        payload_json = message_data['payload']
        stream_data = json.loads(payload_json)
        if not isinstance(stream_data, dict):
            logger.warning("Stream payload is not a JSON object. Skipping.")
            return True
        message_type = stream_data.get("type", "transcription")

        # Health canaries are Redis-only by design. Route them before opening a
        # database session or validating meeting/session/token fields.
        if message_type == COLLECTOR_CANARY_TYPE:
            return await process_collector_canary(stream_data, redis_c)

        meeting: Optional[Meeting] = None
        internal_meeting_id: Optional[int] = None

        async with async_session_local() as db:
            try:
                # Verify MeetingToken and extract claims.
                # Internal Redis stream messages are trusted — if no token is
                # present, fall back to stream_data fields directly.
                token_present = 'token' in stream_data
                token = stream_data.get('token')
                validation = (
                    validate_meeting_token(token)
                    if isinstance(token, str) and token
                    else None
                )
                if validation is not None:
                    internal_meeting_id = _meeting_id(
                        validation.claims.get('meeting_id')
                    )
                    if internal_meeting_id is None:
                        return False
                    if 'meeting_id' in stream_data:
                        payload_meeting_id = _meeting_id(
                            stream_data.get('meeting_id')
                        )
                        if payload_meeting_id != internal_meeting_id:
                            logger.warning(
                                "Message %s (type: %s) has a MeetingToken/payload "
                                "meeting mismatch. Leaving pending.",
                                message_id,
                                message_type,
                            )
                            return False
                    if validation.expired:
                        logger.info(
                            "Message %s (type: %s) accepted with an authentic "
                            "expired MeetingToken at the internal queue boundary.",
                            message_id,
                            message_type,
                        )
                elif not token_present:
                    # No token provided — trusted internal message
                    raw_mid = stream_data.get('meeting_id')
                    internal_meeting_id = _meeting_id(raw_mid)
                    if internal_meeting_id is None:
                        logger.warning(f"Message {message_id} (type: {message_type}) has no token and no meeting_id. Skipping.")
                        return True
                    logger.debug(f"Message {message_id} accepted without token (internal stream)")
                else:
                    logger.warning(
                        "Message %s (type: %s) failed MeetingToken verification. "
                        "Leaving pending.",
                        message_id,
                        message_type,
                    )
                    return False

                # Process different message types
                if message_type == "session_start":
                    # Fetch meeting by id for session creation (rare path; acceptable DB hit)
                    meeting = await db.get(Meeting, internal_meeting_id)
                    if not meeting:
                        logger.warning(f"Session start for unknown meeting_id {internal_meeting_id}. Skipping.")
                        return True
                    return await process_session_start_event(message_id, stream_data, db, None, meeting, redis_c)
                elif message_type == "transcription":
                    pass # Continue with transcription processing (legacy)
                elif message_type == "transcript":
                    # New format: per-speaker bundle with confirmed + pending
                    return await process_transcript_bundle(message_id, stream_data, internal_meeting_id, redis_c)
                elif message_type == "session_end": # NEW: Handle session_end for cleanup
                    session_uid = stream_data.get('uid')
                    if not session_uid:
                        logger.warning(f"Message {message_id} (type: session_end) missing 'uid'. Skipping cleanup.")
                        return True # Cannot process without UID, but ack

                    speaker_event_key = f"{REDIS_SPEAKER_EVENT_KEY_PREFIX}:{session_uid}"
                    session_start_cache_key = f"meeting_session:{session_uid}:start"
                    try:
                        deleted_count = await redis_c.delete(speaker_event_key, session_start_cache_key)
                        logger.info(f"Processed session_end for UID '{session_uid}'. Deleted speaker events and session start cache from Redis (count: {deleted_count}).")
                    except redis.exceptions.RedisError as e_redis:
                        logger.error(f"Redis error deleting keys for UID '{session_uid}' on session_end: {e_redis}")
                        return False # Retryable Redis error
                    return True # Successfully processed session_end
                else:
                    logger.warning(f"Message {message_id} has unknown type '{message_type}'. Skipping.")
                    return True

            except ValueError as ve: # Raised by get_user_by_token or other validation
                logger.warning(f"Auth/Lookup or validation failed for message {message_id}: {ve}. Skipping.")
                return True
            except Exception as db_err:
                logger.error(f"DB/Lookup error preparing for message {message_id}: {db_err}", exc_info=True)
                await db.rollback()
                return False

            # --- Transcription type processing ---
            required_fields_transcription = ["segments"]
            if not all(field in stream_data for field in required_fields_transcription):
                 logger.warning(f"Transcription message {message_id} payload missing 'segments' field. Skipping. Payload: {payload_json[:200]}...")
                 return True

            segment_count = 0
            hash_key = f"meeting:{internal_meeting_id}:segments"
            segments_to_store = {}
            session_uid_from_payload = stream_data.get('uid')

            if not session_uid_from_payload:
                logger.warning(f"[Msg {message_id}/Meet {internal_meeting_id}] Message missing 'uid' for transcription segments. Cannot map speakers. Segments in this message will not have speaker info.")

            for i, segment in enumerate(stream_data.get('segments', [])):
                 if not isinstance(segment, dict) or segment.get('start') is None or segment.get('end') is None:
                     logger.warning(f"[Msg {message_id}/Meet {internal_meeting_id}] Skipping segment {i} missing structure or 'start'/'end': {segment}")
                     continue
                 try:
                     start_time_float = float(segment['start'])
                     end_time_float = float(segment['end'])
                     text_content = segment.get('text') or ""
                     language_content = segment.get('language')
                     completed_content = bool(segment.get('completed', False))
                 except (ValueError, TypeError) as time_err:
                     logger.warning(f"[Msg {message_id}/Meet {internal_meeting_id}] Skipping segment {i} invalid time format: {time_err} - Segment: {segment}")
                     continue

                 # Fix inverted timestamps
                 if end_time_float < start_time_float:
                     start_time_float, end_time_float = end_time_float, start_time_float
                     logger.warning(f"[Msg {message_id}/Meet {internal_meeting_id}] Corrected inverted times to start={start_time_float}, end={end_time_float}")

                 # Skip zero/negative duration segments
                 if end_time_float - start_time_float < 1e-3:
                     logger.debug(f"[Msg {message_id}/Meet {internal_meeting_id}] Skipping ~zero-length segment: {segment}")
                     continue

                 # Use segment_id as Redis Hash key (stable identity)
                 segment_id = segment.get('segment_id')
                 if not segment_id:
                     logger.error(f"[Msg {message_id}/Meet {internal_meeting_id}] Segment {i} missing segment_id. Skipping.")
                     continue
                 start_time_key = segment_id

                 # Speaker comes from bot (producer-labeled). No mapping needed.
                 mapped_speaker_name = segment.get('speaker')
                 abs_start_iso = segment.get('absolute_start_time')
                 abs_end_iso = segment.get('absolute_end_time')

                 segment_redis_data = {
                     "text": text_content,
                     "start_time": start_time_float,
                     "end_time": end_time_float,
                     "language": language_content,
                     "completed": completed_content,
                     "updated_at": datetime.now(timezone.utc).isoformat(),
                     "session_uid": session_uid_from_payload,
                     "speaker": mapped_speaker_name,
                     "speaker_mapping_status": "PRODUCER_LABELED",
                     "segment_id": segment_id,
                 }
                 if abs_start_iso:
                     segment_redis_data["absolute_start_time"] = abs_start_iso
                 if abs_end_iso:
                     segment_redis_data["absolute_end_time"] = abs_end_iso

                 # Always store — no change detection needed (persistence only)
                 segments_to_store[start_time_key] = json.dumps(segment_redis_data)
                 segment_count += 1

            if segment_count > 0:
                try:
                    async with redis_c.pipeline(transaction=True) as pipe:
                        pipe.sadd("active_meetings", str(internal_meeting_id))
                        pipe.expire(hash_key, REDIS_SEGMENT_TTL)
                        if segments_to_store:
                            pipe.hset(hash_key, mapping=segments_to_store)
                        results = await pipe.execute()
                        if any(res is None for res in results):
                            logger.error(f"Redis pipeline command failed critically for message {message_id}. Results: {results}")
                            return False
                        logger.info(f"Stored/Updated {segment_count} segments in Redis from message {message_id} for meeting {internal_meeting_id}. Results: {results}")
                except redis.exceptions.RedisError as redis_err:
                    logger.error(f"Redis pipeline error storing segments for message {message_id}: {redis_err}", exc_info=True)
                    return False
                except Exception as pipe_err:
                     logger.error(f"Unexpected pipeline error storing segments for message {message_id}: {pipe_err}", exc_info=True)
                     return False

                logger.debug(f"Stored {segment_count} segments for meeting {internal_meeting_id} (persistence only, no WS publish)")
            else:
                logger.info(f"No valid segments found in message {message_id} for meeting {internal_meeting_id} to store in Redis.")
            return True

    except json.JSONDecodeError as e:
        logger.error(
            "Failed to parse JSON stream payload (%s). Acking to avoid a retry loop.",
            type(e).__name__,
        )
        return True
    except Exception as e:
        logger.error(f"Unexpected error in process_stream_message for {message_id}: {e}", exc_info=True)
        return False

async def process_transcript_bundle(message_id: str, stream_data: Dict[str, Any], meeting_id: int, redis_c: aioredis.Redis) -> bool:
    """Process new-format transcript bundle: confirmed + pending per speaker.
    Stores confirmed in Redis Hash (by segment_id), publishes to WS as atomic bundle.
    """
    try:
        speaker = stream_data.get('speaker', '')
        confirmed_segs = stream_data.get('confirmed', [])
        pending_segs = stream_data.get('pending', [])
        session_uid = stream_data.get('uid')
        hash_key = f"meeting:{meeting_id}:segments"
        now_iso = datetime.now(timezone.utc).isoformat()

        # Store confirmed segments in Redis Hash (by segment_id)
        if confirmed_segs:
            async with redis_c.pipeline(transaction=True) as pipe:
                pipe.sadd("active_meetings", str(meeting_id))
                pipe.expire(hash_key, REDIS_SEGMENT_TTL)
                for seg in confirmed_segs:
                    seg_id = seg.get('segment_id')
                    if not seg_id or not seg.get('text', '').strip():
                        continue
                    redis_data = {
                        "text": seg['text'], "start_time": seg.get('start', 0),
                        "end_time": seg.get('end', 0), "language": seg.get('language'),
                        "completed": True, "updated_at": now_iso,
                        "session_uid": session_uid, "speaker": seg.get('speaker', speaker),
                        "speaker_mapping_status": "PRODUCER_LABELED",
                        "segment_id": seg_id,
                    }
                    if seg.get('absolute_start_time'):
                        redis_data["absolute_start_time"] = seg['absolute_start_time']
                    if seg.get('absolute_end_time'):
                        redis_data["absolute_end_time"] = seg['absolute_end_time']
                    pipe.hset(hash_key, seg_id, json.dumps(redis_data))
                await pipe.execute()
            logger.info(f"[Transcript] Stored {len(confirmed_segs)} confirmed for meeting {meeting_id} speaker {speaker}")

        # Store pending snapshot (full replace per speaker, short TTL)
        pending_key = f"meeting:{meeting_id}:pending:{speaker}"
        if pending_segs:
            await redis_c.set(pending_key, json.dumps(pending_segs), ex=60)
        else:
            await redis_c.delete(pending_key)

        logger.info(f"[Transcript] Stored {len(confirmed_segs)}C + {len(pending_segs)}P for meeting {meeting_id} speaker {speaker} (persistence only)")

        return True
    except Exception as e:
        logger.error(f"[Transcript] Error processing bundle {message_id}: {e}", exc_info=True)
        return False


async def process_speaker_event_message(message_id: str, event_data: Dict[str, Any], redis_c: aioredis.Redis) -> bool:
    """Processes a single speaker event message from the Redis stream.
    Stores the event in a Redis Sorted Set keyed by session_uid.
    Returns True if processing is considered complete (can be ACKed),
    False if a potentially recoverable error occurred (should not be ACKed).
    """
    try:
        # Validate required fields for speaker event
        required_fields = ["uid", "relative_client_timestamp_ms", "event_type", "participant_name"]
        if not all(field in event_data for field in required_fields):
            logger.warning(f"[SpeakerProcessor] Speaker event message {message_id} missing required fields. Skipping. Data: {event_data}")
            return True  # Handled error (bad data), OK to ACK

        session_uid = event_data["uid"]
        try:
            # Ensure timestamp is a float for Redis score
            relative_timestamp_ms = float(event_data["relative_client_timestamp_ms"])
        except ValueError:
            logger.warning(f"[SpeakerProcessor] Invalid relative_client_timestamp_ms '{event_data['relative_client_timestamp_ms']}' for message {message_id}. Skipping.")
            return True # Bad data, OK to ACK

        # The entire event_data (which is the payload) will be stored as the value
        event_payload_json = json.dumps(event_data)

        sorted_set_key = f"{REDIS_SPEAKER_EVENT_KEY_PREFIX}:{session_uid}"

        async with redis_c.pipeline(transaction=True) as pipe:
            pipe.zadd(sorted_set_key, {event_payload_json: relative_timestamp_ms})
            pipe.expire(sorted_set_key, REDIS_SPEAKER_EVENT_TTL)
            await pipe.execute()

        logger.debug(f"[SpeakerProcessor] Stored speaker event for UID '{session_uid}' at {relative_timestamp_ms}ms. Key: {sorted_set_key}. Message ID: {message_id}")
        return True

    except json.JSONDecodeError as json_err:
        logger.error(f"[SpeakerProcessor] Error serializing speaker event payload to JSON for message {message_id}: {json_err}. Data: {event_data}")
        return True # Cannot process, but ack to avoid loop with bad data format.
    except redis.exceptions.RedisError as e_redis:
        logger.error(f"[SpeakerProcessor] Redis error processing speaker event message {message_id}: {e_redis}", exc_info=True)
        return False  # Potentially recoverable Redis error, DO NOT ACK
    except Exception as e:
        logger.error(f"[SpeakerProcessor] Unexpected error in process_speaker_event_message for {message_id}: {e}", exc_info=True)
        return False # Unexpected error, DO NOT ACK
