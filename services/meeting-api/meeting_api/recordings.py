"""/recordings/* and /internal/recordings/upload endpoints.

Recording management — /recordings/* and /internal/recordings/upload endpoints.
"""

import asyncio
import hashlib
import json
import logging
import os
import uuid as uuid_lib
from datetime import datetime
from typing import Any, Dict, List, Optional
from urllib.parse import quote

from fastapi import APIRouter, Depends, File, Form, HTTPException, Query, Request, Response, UploadFile
from fastapi.responses import JSONResponse
from sqlalchemy import and_, desc, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select
from sqlalchemy.orm import attributes

from .database import async_session_local, get_db
from .models import Meeting, MeetingSession, Recording, MediaFile
from .recording_spool import (
    RecordingChunk,
    RecordingObjectConflict,
    RecordingSpool,
    ensure_recording_object,
)
from .schemas import (
    RecordingResponse,
    RecordingListResponse,
    RecordingStatus,
    RecordingSource,
)
from .storage import create_storage_client

from .auth import get_user_and_token
from .config import get_recording_metadata_mode
from .webhooks import send_event_webhook

logger = logging.getLogger("meeting_api.recordings")

router = APIRouter()

# --- Storage client (lazy init) ---
_storage_client = None
_recording_spool = None
_spool_replay_task: Optional[asyncio.Task] = None
_spool_replay_stop: Optional[asyncio.Event] = None


def get_storage_client():
    global _storage_client
    if _storage_client is None:
        _storage_client = create_storage_client()
    return _storage_client


def get_recording_spool() -> RecordingSpool:
    global _recording_spool
    if _recording_spool is None:
        _recording_spool = RecordingSpool()
    return _recording_spool


def _new_recording_numeric_id() -> int:
    return int(uuid_lib.uuid4().int % 900000000000 + 100000000000)


def _recording_numeric_id_for_session(
    meeting_id: int,
    user_id: int,
    session_uid: str,
) -> int:
    """Return a stable JSONB recording ID before the first metadata commit.

    During an object-store outage no chunk can materialize the recording in
    ``meeting.data``. A random ID per request would therefore scatter one
    session's chunks across unrelated prefixes and make master assembly miss
    all but the first prefix. The namespaced digest keeps every pre-metadata
    chunk on the same prefix while retaining the existing 12-digit ID shape.
    """
    identity = f"vexa-recording-v1\0{user_id}\0{meeting_id}\0{session_uid}"
    digest = hashlib.sha256(identity.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big") % 900000000000 + 100000000000


def _storage_key_segment(value: Any, field_name: str) -> str:
    """Encode one caller-controlled value as exactly one object-key segment."""
    if not isinstance(value, str) or not value or len(value) > 512:
        raise HTTPException(status_code=422, detail=f"Invalid {field_name}")
    if value in {".", ".."} or any(
        ord(character) < 32 or ord(character) == 127 for character in value
    ):
        raise HTTPException(status_code=422, detail=f"Invalid {field_name}")
    return quote(value, safe="-_.")


def _to_bool(value, default: bool = False) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "on"}
    return default


def _normalize_meeting_recording(recording: Dict[str, Any], meeting_id: int) -> Dict[str, Any]:
    rec = dict(recording or {})
    rec["meeting_id"] = rec.get("meeting_id") or meeting_id
    rec["source"] = rec.get("source") or RecordingSource.BOT.value
    rec["status"] = rec.get("status") or RecordingStatus.COMPLETED.value
    rec["media_files"] = rec.get("media_files") or []
    return rec


async def _list_meeting_data_recordings(db: AsyncSession, user_id: int, meeting_id: Optional[int] = None) -> List[Dict]:
    stmt = select(Meeting).where(Meeting.user_id == user_id)
    if meeting_id is not None:
        stmt = stmt.where(Meeting.id == meeting_id)
    result = await db.execute(stmt)
    meetings = result.scalars().all()
    recordings: List[Dict] = []
    for m in meetings:
        if not isinstance(m.data, dict):
            continue
        for rec in m.data.get("recordings") or []:
            if isinstance(rec, dict):
                recordings.append(_normalize_meeting_recording(rec, m.id))
    recordings.sort(key=lambda r: r.get("created_at") or "", reverse=True)
    return recordings


async def _find_meeting_data_recording(db: AsyncSession, user_id: int, recording_id: int):
    # Use JSONB containment to find only meetings whose data->'recordings' array
    # contains an object with the target id, instead of scanning all user meetings.
    stmt = (
        select(Meeting)
        .where(
            Meeting.user_id == user_id,
            Meeting.data.isnot(None),
            Meeting.data["recordings"].cast(JSONB).isnot(None),
        )
        .where(
            text("data->'recordings' @> cast(:pattern as jsonb)").bindparams(
                pattern=json.dumps([{"id": recording_id}])
            )
        )
    )
    result = await db.execute(stmt)
    for m in result.scalars().all():
        if not isinstance(m.data, dict):
            continue
        for rec in m.data.get("recordings") or []:
            if isinstance(rec, dict) and int(rec.get("id", -1)) == recording_id:
                return m, _normalize_meeting_recording(rec, m.id)
    return None, None


def _chunk_history_value(chunk: RecordingChunk) -> dict[str, Any]:
    return {
        "receipt_ids": [chunk.receipt_id],
        "accepted_at": chunk.accepted_at,
        "meeting_id": chunk.meeting_id,
        "user_id": chunk.user_id,
        "recording_id": chunk.recording_id,
        "session_uid": chunk.session_uid,
        "media_type": chunk.media_type,
        "media_format": chunk.media_format,
        "duration_seconds": chunk.duration_seconds,
        "sample_rate": chunk.sample_rate,
        "is_final": chunk.is_final,
        "chunk_seq": chunk.chunk_seq,
        "storage_path": chunk.storage_path,
        "storage_backend": chunk.storage_backend,
        "content_type": chunk.content_type,
        "file_size_bytes": chunk.file_size_bytes,
        "payload_sha256": chunk.payload_sha256,
        "request_metadata": dict(chunk.request_metadata),
    }


def _merge_chunk_history(
    prior_history: Any,
    chunk: RecordingChunk,
) -> tuple[dict[str, Any], bool]:
    """Return updated per-sequence history and whether bytes were duplicate."""
    history = dict(prior_history) if isinstance(prior_history, dict) else {}
    sequence_key = str(chunk.chunk_seq)
    prior = history.get(sequence_key)
    if isinstance(prior, dict):
        if prior.get("payload_sha256") != chunk.payload_sha256:
            raise RecordingObjectConflict(
                "same recording session/media/chunk sequence has different bytes"
            )
        merged = dict(prior)
        receipt_ids = list(merged.get("receipt_ids") or [])
        if chunk.receipt_id not in receipt_ids:
            receipt_ids.append(chunk.receipt_id)
        merged["receipt_ids"] = receipt_ids
        merged["is_final"] = bool(merged.get("is_final")) or chunk.is_final
        history[sequence_key] = merged
        return history, True
    history[sequence_key] = _chunk_history_value(chunk)
    return history, False


def _receipt_in_history(history: Any, chunk: RecordingChunk) -> bool:
    if not isinstance(history, dict):
        return False
    item = history.get(str(chunk.chunk_seq))
    if not isinstance(item, dict):
        return False
    return (
        item.get("payload_sha256") == chunk.payload_sha256
        and chunk.receipt_id in (item.get("receipt_ids") or [])
    )


def _safe_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError, OverflowError):
        return default


def _recording_result(
    chunk: RecordingChunk,
    *,
    recording_id: int,
    status_value: str,
    media_file_id: Optional[int],
) -> dict[str, Any]:
    return {
        "recording_id": recording_id,
        "media_file_id": media_file_id,
        "storage_path": chunk.storage_path,
        "status": status_value,
        "chunk_seq": chunk.chunk_seq,
    }


async def _materialize_meeting_data_chunk(
    db: AsyncSession,
    chunk: RecordingChunk,
) -> dict[str, Any]:
    locked_meeting = (
        await db.execute(
            select(Meeting)
            .where(Meeting.id == chunk.meeting_id)
            .with_for_update()
        )
    ).scalar_one()
    meeting_data = dict(locked_meeting.data or {})
    recordings = list(meeting_data.get("recordings") or [])
    existing_index: Optional[int] = None
    existing_recording: Optional[dict[str, Any]] = None
    for index, candidate in enumerate(recordings):
        if (
            isinstance(candidate, dict)
            and candidate.get("session_uid") == chunk.session_uid
            and candidate.get("source") == RecordingSource.BOT.value
        ):
            existing_index = index
            existing_recording = candidate
            break

    if existing_recording is None:
        recording = {
            "id": chunk.recording_id,
            "meeting_id": chunk.meeting_id,
            "user_id": chunk.user_id,
            "session_uid": chunk.session_uid,
            "source": RecordingSource.BOT.value,
            "status": (
                RecordingStatus.COMPLETED.value
                if chunk.is_final
                else RecordingStatus.IN_PROGRESS.value
            ),
            "created_at": chunk.accepted_at,
            "completed_at": chunk.accepted_at if chunk.is_final else None,
            "media_files": [],
        }
        existing_index = len(recordings)
        recordings.append(recording)
        was_completed = False
    else:
        recording = dict(existing_recording)
        was_completed = recording.get("status") == RecordingStatus.COMPLETED.value

    prior_media_files = list(recording.get("media_files") or [])
    prior_same_type = next(
        (
            item
            for item in prior_media_files
            if isinstance(item, dict) and item.get("type") == chunk.media_type
        ),
        None,
    )
    prior_same_type = dict(prior_same_type or {})
    history, duplicate_bytes = _merge_chunk_history(
        prior_same_type.get("ingested_chunks"),
        chunk,
    )

    # Upgrade-safe retry recognition for rows written before receipt history
    # existed. A retry of the same current path/seq/size is metadata-only.
    legacy_duplicate = (
        bool(prior_same_type)
        and not prior_same_type.get("ingested_chunks")
        and _safe_int(prior_same_type.get("chunk_seq"), -1) == chunk.chunk_seq
        and prior_same_type.get("storage_path") == chunk.storage_path
        and _safe_int(
            prior_same_type.get("last_chunk_size_bytes")
            or prior_same_type.get("file_size_bytes"),
            -1,
        )
        == chunk.file_size_bytes
    )
    duplicate_bytes = duplicate_bytes or legacy_duplicate

    prior_bytes = _safe_int(prior_same_type.get("file_size_bytes"), 0)
    prior_chunk_count = _safe_int(
        prior_same_type.get("chunk_count"),
        1 if prior_same_type else 0,
    )
    prior_sequence = _safe_int(prior_same_type.get("chunk_seq"), -1)
    advance_latest = not prior_same_type or chunk.chunk_seq >= prior_sequence
    prior_storage_path = str(prior_same_type.get("storage_path") or "")
    master_finalized = (
        prior_storage_path.endswith("/audio/master.webm")
        or prior_storage_path.endswith("/audio/master.wav")
        or bool(prior_same_type.get("is_final"))
    )

    if duplicate_bytes:
        cumulative_bytes = prior_bytes
        cumulative_chunk_count = prior_chunk_count
    else:
        cumulative_bytes = prior_bytes + chunk.file_size_bytes
        cumulative_chunk_count = prior_chunk_count + 1

    latest_storage_path = (
        prior_storage_path
        if master_finalized or (prior_same_type and not advance_latest)
        else chunk.storage_path
    )
    latest_format = (
        prior_same_type.get("format")
        if prior_same_type and not advance_latest
        else chunk.media_format
    )
    latest_duration = (
        prior_same_type.get("duration_seconds")
        if prior_same_type and not advance_latest
        else chunk.duration_seconds
    )
    latest_sequence = max(prior_sequence, chunk.chunk_seq)
    latest_last_size = (
        prior_same_type.get("last_chunk_size_bytes")
        if prior_same_type and not advance_latest
        else chunk.file_size_bytes
    )
    latest_metadata = dict(prior_same_type.get("metadata") or {})
    if advance_latest:
        if chunk.sample_rate is not None:
            latest_metadata["sample_rate"] = chunk.sample_rate
        latest_metadata["request_metadata"] = dict(chunk.request_metadata)

    media_file = {
        **prior_same_type,
        "id": prior_same_type.get("id") or _new_recording_numeric_id(),
        "type": chunk.media_type,
        "format": latest_format,
        "storage_path": latest_storage_path,
        "storage_backend": chunk.storage_backend,
        "file_size_bytes": cumulative_bytes,
        "last_chunk_size_bytes": latest_last_size,
        "chunk_count": cumulative_chunk_count,
        "duration_seconds": latest_duration,
        "chunk_seq": latest_sequence,
        "first_chunk_at": prior_same_type.get("first_chunk_at") or chunk.accepted_at,
        "metadata": latest_metadata,
        "created_at": prior_same_type.get("created_at") or chunk.accepted_at,
        "is_final": master_finalized or bool(prior_same_type.get("is_final")) or chunk.is_final,
        "ingested_chunks": history,
    }

    recording["media_files"] = [
        item
        for item in prior_media_files
        if not (isinstance(item, dict) and item.get("type") == chunk.media_type)
    ] + [media_file]
    transitioned_to_completed = chunk.is_final and not was_completed
    if chunk.is_final:
        recording["status"] = RecordingStatus.COMPLETED.value
        recording["completed_at"] = recording.get("completed_at") or chunk.accepted_at
    elif not was_completed:
        recording["status"] = RecordingStatus.IN_PROGRESS.value

    assert existing_index is not None
    recordings[existing_index] = recording
    meeting_data["recordings"] = recordings
    locked_meeting.data = meeting_data
    attributes.flag_modified(locked_meeting, "data")
    await db.commit()

    logger.info(
        "[recording-ingest] meeting_id=%s recording_id=%s media_type=%s "
        "chunk_seq=%s receipt=%s duplicate=%s is_final=%s",
        chunk.meeting_id,
        recording["id"],
        chunk.media_type,
        chunk.chunk_seq,
        chunk.receipt_id[:12],
        duplicate_bytes,
        chunk.is_final,
    )
    if transitioned_to_completed:
        asyncio.create_task(
            send_event_webhook(
                chunk.meeting_id,
                "recording.completed",
                {"recording": recording},
            )
        )
    return _recording_result(
        chunk,
        recording_id=recording["id"],
        status_value=recording["status"],
        media_file_id=media_file["id"] if chunk.is_final else None,
    )


async def _materialize_db_chunk(
    db: AsyncSession,
    chunk: RecordingChunk,
) -> dict[str, Any]:
    recording = (
        await db.execute(
            select(Recording)
            .where(
                Recording.meeting_id == chunk.meeting_id,
                Recording.session_uid == chunk.session_uid,
                Recording.source == "bot",
            )
            .with_for_update()
        )
    ).scalars().first()
    if recording is None:
        recording = Recording(
            id=chunk.recording_id,
            meeting_id=chunk.meeting_id,
            user_id=chunk.user_id,
            session_uid=chunk.session_uid,
            source="bot",
            status="uploading",
        )
        db.add(recording)
        await db.flush()

    media_file = (
        await db.execute(
            select(MediaFile)
            .where(
                MediaFile.recording_id == recording.id,
                MediaFile.type == chunk.media_type,
            )
            .with_for_update()
        )
    ).scalars().first()
    was_completed = recording.status == "completed"
    prior_metadata = dict(media_file.extra_metadata or {}) if media_file else {}
    history, duplicate_bytes = _merge_chunk_history(
        prior_metadata.get("ingested_chunks"),
        chunk,
    )
    if media_file and not prior_metadata.get("ingested_chunks"):
        duplicate_bytes = duplicate_bytes or (
            _safe_int(prior_metadata.get("chunk_seq"), -1) == chunk.chunk_seq
            and media_file.storage_path == chunk.storage_path
            and _safe_int(media_file.file_size_bytes, -1) == chunk.file_size_bytes
        )

    if media_file is None:
        media_file = MediaFile(
            recording_id=recording.id,
            type=chunk.media_type,
            format=chunk.media_format,
            storage_path=chunk.storage_path,
            storage_backend=chunk.storage_backend,
            file_size_bytes=0,
            duration_seconds=chunk.duration_seconds,
            extra_metadata={},
        )
        db.add(media_file)

    prior_sequence = _safe_int(prior_metadata.get("chunk_seq"), -1)
    advance_latest = chunk.chunk_seq >= prior_sequence
    if not duplicate_bytes:
        media_file.file_size_bytes = _safe_int(media_file.file_size_bytes, 0) + chunk.file_size_bytes
        prior_metadata["chunk_count"] = _safe_int(prior_metadata.get("chunk_count"), 0) + 1
    if advance_latest and not bool(prior_metadata.get("is_final")):
        media_file.format = chunk.media_format
        media_file.storage_path = chunk.storage_path
        media_file.storage_backend = chunk.storage_backend
        media_file.duration_seconds = chunk.duration_seconds
        prior_metadata["chunk_seq"] = chunk.chunk_seq
        prior_metadata["last_chunk_size_bytes"] = chunk.file_size_bytes
        prior_metadata["sample_rate"] = chunk.sample_rate
        prior_metadata["request_metadata"] = dict(chunk.request_metadata)
    prior_metadata["is_final"] = bool(prior_metadata.get("is_final")) or chunk.is_final
    prior_metadata["ingested_chunks"] = history
    media_file.extra_metadata = prior_metadata

    if chunk.is_final:
        recording.status = "completed"
        recording.completed_at = recording.completed_at or datetime.utcnow()
    elif not was_completed:
        recording.status = "uploading"
    await db.commit()
    await db.refresh(recording)
    await db.refresh(media_file)

    if chunk.is_final and not was_completed:
        asyncio.create_task(
            send_event_webhook(
                chunk.meeting_id,
                "recording.completed",
                {
                    "recording": {
                        "id": recording.id,
                        "meeting_id": recording.meeting_id,
                        "session_uid": chunk.session_uid,
                        "status": recording.status,
                        "media_file_id": media_file.id,
                        "file_size_bytes": media_file.file_size_bytes,
                        "media_type": chunk.media_type,
                        "media_format": chunk.media_format,
                    }
                },
            )
        )
    return _recording_result(
        chunk,
        recording_id=recording.id,
        status_value=recording.status,
        media_file_id=media_file.id if chunk.is_final else None,
    )


async def _materialize_recording_chunk(
    db: AsyncSession,
    chunk: RecordingChunk,
) -> dict[str, Any]:
    if chunk.metadata_mode == "meeting_data":
        return await _materialize_meeting_data_chunk(db, chunk)
    return await _materialize_db_chunk(db, chunk)


async def _verify_recording_chunk(db: AsyncSession, chunk: RecordingChunk) -> bool:
    if chunk.metadata_mode == "meeting_data":
        meeting = await db.get(Meeting, chunk.meeting_id)
        if meeting is None or not isinstance(meeting.data, dict):
            return False
        for recording in meeting.data.get("recordings") or []:
            if not isinstance(recording, dict) or recording.get("session_uid") != chunk.session_uid:
                continue
            for media_file in recording.get("media_files") or []:
                if (
                    isinstance(media_file, dict)
                    and media_file.get("type") == chunk.media_type
                    and _receipt_in_history(media_file.get("ingested_chunks"), chunk)
                ):
                    return True
        return False

    recording = (
        await db.execute(
            select(Recording).where(
                Recording.meeting_id == chunk.meeting_id,
                Recording.session_uid == chunk.session_uid,
                Recording.source == "bot",
            )
        )
    ).scalars().first()
    if recording is None:
        return False
    media_file = (
        await db.execute(
            select(MediaFile).where(
                MediaFile.recording_id == recording.id,
                MediaFile.type == chunk.media_type,
            )
        )
    ).scalars().first()
    return bool(
        media_file
        and _receipt_in_history(
            (media_file.extra_metadata or {}).get("ingested_chunks"),
            chunk,
        )
    )


def _spooled_result(chunk: RecordingChunk) -> dict[str, Any]:
    return {
        "recording_id": chunk.recording_id,
        "media_file_id": None,
        "storage_path": chunk.storage_path,
        "status": "spooled",
        "chunk_seq": chunk.chunk_seq,
        "spool_id": chunk.receipt_id,
    }


async def _accept_spooled_chunk(
    db: AsyncSession,
    chunk: RecordingChunk,
    failure: Exception,
) -> Response:
    logger.warning(
        "[recording-spool] preserving meeting_id=%s session_uid=%s "
        "media_type=%s chunk_seq=%s after %s",
        chunk.meeting_id,
        chunk.session_uid,
        chunk.media_type,
        chunk.chunk_seq,
        type(failure).__name__,
        exc_info=True,
    )
    try:
        await db.rollback()
    except Exception:
        logger.error(
            "[recording-spool] database rollback failed after spool commit "
            "receipt=%s; durable spool remains authoritative",
            chunk.receipt_id[:12],
            exc_info=True,
        )
    logger.warning(
        "[recording-spool] accepted receipt=%s bytes=%s",
        chunk.receipt_id[:12],
        chunk.file_size_bytes,
    )
    return JSONResponse(status_code=202, content=_spooled_result(chunk))


async def _persist_recording_chunk_write_ahead(
    db: AsyncSession,
    chunk: RecordingChunk,
    payload: bytes,
) -> RecordingChunk:
    """Fsync a canonical replay source before any object-store side effect."""
    try:
        entry = await asyncio.to_thread(get_recording_spool().persist, chunk, payload)
    except Exception as spool_error:
        try:
            await db.rollback()
        except Exception:
            logger.error(
                "[recording-spool] database rollback failed after spool persist failure",
                exc_info=True,
            )
        logger.critical(
            "[recording-spool] write-ahead persist failed for meeting_id=%s "
            "media_type=%s chunk_seq=%s error_type=%s",
            chunk.meeting_id,
            chunk.media_type,
            chunk.chunk_seq,
            type(spool_error).__name__,
            exc_info=True,
        )
        raise HTTPException(
            status_code=500,
            detail="Recording could not be durably accepted",
        ) from spool_error
    # A retry may have generated a different transient normalized-row ID and
    # object path. The first fsync-committed entry is the canonical identity.
    return entry.chunk


async def replay_recording_spool_once(
    *,
    spool: Optional[RecordingSpool] = None,
    storage_factory=None,
    session_factory=None,
) -> dict[str, int]:
    spool = spool or get_recording_spool()
    storage_factory = storage_factory or get_storage_client
    session_factory = session_factory or async_session_local

    async def materialize(chunk: RecordingChunk) -> None:
        async with session_factory() as db:
            try:
                await _materialize_recording_chunk(db, chunk)
            except Exception:
                await db.rollback()
                raise

    async def verify(chunk: RecordingChunk) -> bool:
        async with session_factory() as db:
            return await _verify_recording_chunk(db, chunk)

    return await spool.replay_once(
        storage_factory=storage_factory,
        materialize=materialize,
        verify_metadata=verify,
    )


async def _recording_spool_replay_loop(
    spool: RecordingSpool,
    stop_event: asyncio.Event,
) -> None:
    interval = max(
        1.0,
        float(os.getenv("RECORDING_SPOOL_REPLAY_INTERVAL_SECONDS", "30")),
    )
    while not stop_event.is_set():
        try:
            stats = await replay_recording_spool_once(spool=spool)
            if any(stats.values()):
                logger.info("[recording-spool] replay pass %s", stats)
        except Exception as exc:
            spool.last_error_type = type(exc).__name__
            logger.error(
                "[recording-spool] replay pass crashed; source entries remain",
                exc_info=True,
            )
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval)
        except asyncio.TimeoutError:
            continue


def start_recording_spool_replay() -> asyncio.Task:
    global _spool_replay_stop, _spool_replay_task
    if _spool_replay_task is not None and not _spool_replay_task.done():
        return _spool_replay_task
    spool = get_recording_spool()
    isolated = spool.recover_startup_partials()
    if isolated:
        logger.error(
            "[recording-spool] isolated %s interrupted partial entries at startup",
            isolated,
        )
    _spool_replay_stop = asyncio.Event()
    _spool_replay_task = asyncio.create_task(
        _recording_spool_replay_loop(spool, _spool_replay_stop),
        name="recording-spool-replay",
    )
    return _spool_replay_task


async def stop_recording_spool_replay() -> None:
    global _spool_replay_stop, _spool_replay_task
    if _spool_replay_stop is not None:
        _spool_replay_stop.set()
    if _spool_replay_task is not None and not _spool_replay_task.done():
        _spool_replay_task.cancel()
        try:
            await _spool_replay_task
        except asyncio.CancelledError:
            pass
    _spool_replay_stop = None
    _spool_replay_task = None


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------

@router.post("/internal/recordings/upload", status_code=201, include_in_schema=False)
async def internal_upload_recording(
    file: UploadFile = File(...),
    metadata: Optional[str] = Form(default=None),
    session_uid: Optional[str] = Form(default=None),
    media_type: str = Form(default="audio"),
    media_format: str = Form(default="wav"),
    duration_seconds: Optional[float] = Form(default=None),
    sample_rate: Optional[int] = Form(default=None),
    is_final: bool = Form(default=True),
    # Incremental-upload support (Pack B / issue #218). When the bot uploads
    # per-chunk, `chunk_seq` is incremented per chunk and `is_final` stays
    # False until the last one. Each chunk gets its own object in MinIO under
    # a per-session prefix; each creates a distinct `media_files[]` entry
    # (meeting_data mode) or MediaFile row (DB mode). Recording.status stays
    # IN_PROGRESS until is_final=True — that's the "partial recording" marker.
    # Legacy one-shot callers that don't pass chunk_seq default to 0 with
    # is_final=True; behavior is byte-identical to today for that path.
    chunk_seq: int = Form(default=0),
    db: AsyncSession = Depends(get_db),
):
    meta: dict[str, Any] = {}
    if metadata:
        try:
            parsed_metadata = json.loads(metadata)
        except json.JSONDecodeError:
            raise HTTPException(status_code=422, detail="Invalid JSON in metadata")
        if not isinstance(parsed_metadata, dict):
            raise HTTPException(status_code=422, detail="Recording metadata must be a JSON object")
        meta = parsed_metadata
        session_uid = session_uid or meta.get("session_uid")
        media_type = meta.get("media_type", media_type)
        media_format = meta.get("format", media_format)
        duration_seconds = meta.get("duration_seconds", duration_seconds)
        sample_rate = meta.get("sample_rate", sample_rate)
        if "is_final" in meta:
            is_final = _to_bool(meta.get("is_final"), default=True)
        if "chunk_seq" in meta:
            try:
                chunk_seq = int(meta["chunk_seq"])
            except (TypeError, ValueError):
                pass

    if not session_uid:
        raise HTTPException(status_code=422, detail="session_uid is required")
    safe_session_uid = _storage_key_segment(session_uid, "session_uid")
    safe_media_type = _storage_key_segment(media_type, "media_type")
    safe_media_format = _storage_key_segment(media_format, "media_format")
    if chunk_seq < 0 or chunk_seq > 2_147_483_647:
        raise HTTPException(status_code=422, detail="Invalid chunk_seq")

    session_stmt = select(MeetingSession).where(
        MeetingSession.session_uid == session_uid
    )
    meeting_session = (await db.execute(session_stmt)).scalars().first()
    if not meeting_session:
        if not is_final:
            # Never acknowledge bytes that were neither stored nor spooled.
            # The bot retries non-2xx responses; 425 names the session-creation
            # race without falsely claiming durable acceptance.
            raise HTTPException(
                status_code=425,
                detail=f"Meeting session not ready yet: {session_uid}",
            )
        raise HTTPException(
            status_code=404,
            detail=f"Meeting session not found: {session_uid}",
        )

    meeting = await db.get(Meeting, meeting_session.meeting_id)
    if not meeting:
        raise HTTPException(
            status_code=404,
            detail=f"Meeting not found for session: {session_uid}",
        )

    payload = await file.read()
    metadata_mode = get_recording_metadata_mode()
    use_meeting_data = metadata_mode == "meeting_data"
    recording_id: Optional[int] = None
    if use_meeting_data:
        for recording_data in (meeting.data or {}).get("recordings") or []:
            if (
                isinstance(recording_data, dict)
                and recording_data.get("session_uid") == session_uid
                and recording_data.get("source") == RecordingSource.BOT.value
            ):
                recording_id = _safe_int(recording_data.get("id"), 0) or None
                break
        recording_id = recording_id or _recording_numeric_id_for_session(
            meeting.id,
            meeting.user_id,
            session_uid,
        )
    else:
        recording = (
            await db.execute(
                select(Recording).where(
                    Recording.meeting_id == meeting.id,
                    Recording.session_uid == session_uid,
                    Recording.source == "bot",
                )
            )
        ).scalars().first()
        if recording is None:
            recording = Recording(
                meeting_id=meeting.id,
                user_id=meeting.user_id,
                session_uid=session_uid,
                source="bot",
                status="uploading",
            )
            db.add(recording)
            await db.flush()
        recording_id = int(recording.id)

    storage_path = (
        f"recordings/{meeting.user_id}/{recording_id}/{safe_session_uid}/"
        f"{safe_media_type}/{chunk_seq:06d}.{safe_media_format}"
    )
    content_type = {
        "wav": "audio/wav",
        "webm": "video/webm",
        "opus": "audio/opus",
        "mp3": "audio/mpeg",
        "jpg": "image/jpeg",
        "png": "image/png",
    }.get(media_format, "application/octet-stream")
    chunk = RecordingChunk.create(
        payload=payload,
        meeting_id=meeting.id,
        user_id=meeting.user_id,
        recording_id=recording_id,
        session_uid=session_uid,
        media_type=media_type,
        media_format=media_format,
        duration_seconds=duration_seconds,
        sample_rate=sample_rate,
        is_final=is_final,
        chunk_seq=chunk_seq,
        storage_path=storage_path,
        storage_backend=os.environ.get("STORAGE_BACKEND", "minio"),
        content_type=content_type,
        metadata_mode=metadata_mode,
        request_metadata=meta,
    )
    chunk = await _persist_recording_chunk_write_ahead(db, chunk, payload)

    try:
        storage = get_storage_client()
        await asyncio.to_thread(ensure_recording_object, storage, chunk, payload)
    except Exception as storage_error:
        return await _accept_spooled_chunk(db, chunk, storage_error)

    try:
        return await _materialize_recording_chunk(db, chunk)
    except Exception as metadata_error:
        # The object is durable, but retain a local replay source until the
        # independently committed metadata receipt can be proven as well.
        return await _accept_spooled_chunk(db, chunk, metadata_error)


@router.get("/recordings", response_model=RecordingListResponse, summary="List recordings for the authenticated user")
async def list_recordings(
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    meeting_id: Optional[int] = Query(default=None),
    auth: tuple = Depends(get_user_and_token),
    db: AsyncSession = Depends(get_db),
):
    _, user = auth
    if get_recording_metadata_mode() == "meeting_data":
        recs = await _list_meeting_data_recordings(db, user.id, meeting_id=meeting_id)
        page = recs[offset:offset + limit]
        return RecordingListResponse(recordings=[RecordingResponse.model_validate(r) for r in page])

    stmt = select(Recording).where(Recording.user_id == user.id)
    if meeting_id is not None:
        stmt = stmt.where(Recording.meeting_id == meeting_id)
    stmt = stmt.order_by(desc(Recording.created_at)).offset(offset).limit(limit)
    result = await db.execute(stmt)
    recordings = result.scalars().all()
    items = []
    for rec in recordings:
        await db.refresh(rec, ["media_files"])
        items.append(RecordingResponse.model_validate(rec))
    return RecordingListResponse(recordings=items)


@router.get("/recordings/{recording_id}", response_model=RecordingResponse, summary="Get a single recording")
async def get_recording(
    recording_id: int,
    auth: tuple = Depends(get_user_and_token),
    db: AsyncSession = Depends(get_db),
):
    _, user = auth
    if get_recording_metadata_mode() == "meeting_data":
        _, rec = await _find_meeting_data_recording(db, user.id, recording_id)
        if rec is None:
            raise HTTPException(status_code=404, detail="Recording not found")
        return RecordingResponse.model_validate(rec)

    recording = await db.get(Recording, recording_id)
    if not recording or recording.user_id != user.id:
        raise HTTPException(status_code=404, detail="Recording not found")
    await db.refresh(recording, ["media_files"])
    return RecordingResponse.model_validate(recording)


@router.get("/recordings/{recording_id}/media/{media_file_id}/download", summary="Get presigned download URL for a media file")
async def download_media_file(
    recording_id: int, media_file_id: int,
    auth: tuple = Depends(get_user_and_token),
    db: AsyncSession = Depends(get_db),
):
    """Return a short-lived presigned URL pointing at the master media file in MinIO.

    Pack U.8 (v0.10.6) contract:
    - After Pack U.5+U.6, `recording_finalizer` builds a single
      `<prefix>/master.{webm|wav}` server-side at bot_exit_callback and
      rewrites `media_file.storage_path` to point at it. This endpoint
      hands the dashboard a 1-hour presigned URL to that master so the
      browser can stream directly from MinIO with native HTTP Range
      (no in-process proxying through meeting-api).
    - Option B chosen: return HTTP 200 + JSON `{"url": "<presigned>", ...}`
      rather than a 302 redirect. Keeps the API stable and lets the
      dashboard control the `<audio>` lifecycle (preload, autoplay).
    - TTL: 3600s (1 hour). Long enough for browser playback even on long
      meetings, short enough to limit credential-leak blast radius if
      the URL escapes the dashboard session.
    - `local` storage backend (dev-only) cannot mint presigned URLs; the
      response surfaces a `/raw` fallback path (still proxied in-process).
      For `minio`/`s3` backends, returns the presigned URL directly.
    - 404 when the master file does not yet exist (meeting still in
      progress, finalizer crashed, etc.). Callers MUST handle this.
    """
    content_type_map = {"wav": "audio/wav", "webm": "video/webm", "opus": "audio/opus", "mp3": "audio/mpeg", "jpg": "image/jpeg", "png": "image/png"}
    _, user = auth

    if get_recording_metadata_mode() == "meeting_data":
        _, rec = await _find_meeting_data_recording(db, user.id, recording_id)
        if rec is None:
            raise HTTPException(status_code=404, detail="Recording not found")
        mf = None
        for f in rec.get("media_files") or []:
            if int(f.get("id", -1)) == media_file_id:
                mf = f
                break
        if not mf:
            raise HTTPException(status_code=404, detail="Media file not found")
        fmt = str(mf.get("format", "bin")).lower()
        ct = content_type_map.get(fmt, "application/octet-stream")
        storage_path = mf.get("storage_path")
        storage_backend = mf.get("storage_backend")
        type_label = mf.get("type", "audio")
        file_size = mf.get("file_size_bytes")
    else:
        recording = await db.get(Recording, recording_id)
        if not recording or recording.user_id != user.id:
            raise HTTPException(status_code=404, detail="Recording not found")
        stmt = select(MediaFile).where(and_(MediaFile.id == media_file_id, MediaFile.recording_id == recording_id))
        mf_obj = (await db.execute(stmt)).scalars().first()
        if not mf_obj:
            raise HTTPException(status_code=404, detail="Media file not found")
        fmt = (mf_obj.format or "bin").lower()
        ct = content_type_map.get(fmt, "application/octet-stream")
        storage_path = mf_obj.storage_path
        storage_backend = mf_obj.storage_backend
        type_label = mf_obj.type
        file_size = mf_obj.file_size_bytes

    if not storage_path:
        raise HTTPException(status_code=404, detail="Media file storage path not set")

    storage = get_storage_client()
    # Master may not exist yet: meeting still in progress, or finalizer
    # crashed before producing the concatenated master. Surface a 404 so
    # the dashboard can fall back to /raw (Pack P: this is the LAST
    # allowed fallback in the playback path until master_ready flag exists).
    try:
        master_present = storage.file_exists(storage_path)
    except Exception as e:  # pragma: no cover - defensive
        logger.warning(f"file_exists check failed for {storage_path}: {e}")
        master_present = False
    if not master_present:
        raise HTTPException(status_code=404, detail="Media file content not found in storage")

    if storage_backend == "local":
        # Local backend can't mint presigned URLs (no signed-URL semantics
        # on filesystem). Fall back to the legacy /raw proxy path. This is
        # an explicit per-deployment decision (Pack P), not a runtime
        # fallback — local storage is dev-only.
        url = f"/recordings/{recording_id}/media/{media_file_id}/raw"
    else:
        url = storage.get_presigned_url(storage_path, expires=3600)

    return {
        "url": url,
        "download_url": url,  # legacy alias kept for back-compat with v0.10.5 clients
        "filename": f"{recording_id}_{type_label}.{fmt}",
        "content_type": ct,
        "file_size_bytes": file_size,
        "expires_in": 3600,
    }


# Legacy: in-process proxy through meeting-api. Kept for back-compat with
# clients pre-Pack U.8 (v0.10.6). The new playback path uses /download +
# presigned URLs so the browser streams directly from MinIO with native
# HTTP Range. /raw remains as the LAST allowed fallback when /download
# returns 404 (master not yet built — Pack P).
@router.get("/recordings/{recording_id}/media/{media_file_id}/raw", summary="Download media file content")
async def download_media_file_raw(
    recording_id: int, media_file_id: int,
    request: Request,
    auth: tuple = Depends(get_user_and_token),
    db: AsyncSession = Depends(get_db),
):
    _, user = auth
    content_type_map = {"wav": "audio/wav", "webm": "video/webm", "opus": "audio/opus", "mp3": "audio/mpeg", "jpg": "image/jpeg", "png": "image/png"}

    # Resolve the storage path and content type
    storage_path = None
    ct = "application/octet-stream"
    filename = ""

    if get_recording_metadata_mode() == "meeting_data":
        _, rec = await _find_meeting_data_recording(db, user.id, recording_id)
        if rec is None:
            raise HTTPException(status_code=404, detail="Recording not found")
        for f in rec.get("media_files") or []:
            if int(f.get("id", -1)) == media_file_id:
                storage_path = f.get("storage_path")
                fmt = str(f.get("format", "bin")).lower()
                ct = content_type_map.get(fmt, ct)
                filename = f"{recording_id}_{f.get('type', 'audio')}.{fmt}"
                break
    else:
        recording = await db.get(Recording, recording_id)
        if not recording or recording.user_id != user.id:
            raise HTTPException(status_code=404, detail="Recording not found")
        stmt = select(MediaFile).where(and_(MediaFile.id == media_file_id, MediaFile.recording_id == recording_id))
        mf = (await db.execute(stmt)).scalars().first()
        if mf:
            storage_path = mf.storage_path
            ct = content_type_map.get(mf.format.lower(), ct)
            filename = f"{mf.recording_id}_{mf.type}.{mf.format}"

    if not storage_path:
        raise HTTPException(status_code=404, detail="Media file not found")

    try:
        data = get_storage_client().download_file(storage_path)
    except FileNotFoundError:
        raise HTTPException(status_code=404, detail="Media file content not found in storage")
    except Exception as e:
        logger.error(f"Failed to download media file {media_file_id}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Failed to read media file")

    headers = {"Content-Disposition": f'inline; filename="{filename}"', "Accept-Ranges": "bytes"}

    # Range request support
    range_header = request.headers.get("range")
    if range_header and range_header.startswith("bytes="):
        total = len(data)
        spec = range_header[6:].strip()
        start_s, _, end_s = spec.partition("-")
        start = int(start_s) if start_s else total - int(end_s)
        end = int(end_s) if end_s and start_s else total - 1
        end = min(end, total - 1)
        chunk = data[start:end + 1]
        headers["Content-Range"] = f"bytes {start}-{end}/{total}"
        headers["Content-Length"] = str(len(chunk))
        return Response(content=chunk, media_type=ct, status_code=206, headers=headers)

    return Response(content=data, media_type=ct, headers=headers)


@router.delete("/recordings/{recording_id}", summary="Delete a recording and its media files")
async def delete_recording(
    recording_id: int,
    auth: tuple = Depends(get_user_and_token),
    db: AsyncSession = Depends(get_db),
):
    _, user = auth
    if get_recording_metadata_mode() == "meeting_data":
        meeting, rec = await _find_meeting_data_recording(db, user.id, recording_id)
        if meeting is None or rec is None:
            raise HTTPException(status_code=404, detail="Recording not found")
        storage = get_storage_client()
        for mf in rec.get("media_files") or []:
            path = mf.get("storage_path")
            if path:
                try:
                    storage.delete_file(path)
                except Exception as e:
                    logger.warning(f"Failed to delete {path}: {e}")
        current = dict(meeting.data or {})
        current["recordings"] = [r for r in (current.get("recordings") or []) if not (isinstance(r, dict) and int(r.get("id", -1)) == recording_id)]
        meeting.data = current
        attributes.flag_modified(meeting, "data")
        await db.commit()
        return {"status": "deleted", "recording_id": recording_id}

    recording = await db.get(Recording, recording_id)
    if not recording or recording.user_id != user.id:
        raise HTTPException(status_code=404, detail="Recording not found")
    await db.refresh(recording, ["media_files"])
    storage = get_storage_client()
    for mf in recording.media_files:
        try:
            storage.delete_file(mf.storage_path)
        except Exception as e:
            logger.warning(f"Failed to delete {mf.storage_path}: {e}")
    await db.delete(recording)
    await db.commit()
    return {"status": "deleted", "recording_id": recording_id}
