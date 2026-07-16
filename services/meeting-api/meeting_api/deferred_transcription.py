"""Durable final-transcript recovery from a completed meeting recording.

The live collector remains the primary transcript path.  This module is the
single implementation used by both the authenticated manual endpoint and the
post-meeting/sweep automation when live ASR persisted no rows.

The durable job state lives at ``meetings.data.deferred_transcription``.  A
short PostgreSQL row lock protects each state transition; slow storage,
conversion, and ASR work runs outside a database transaction under a bounded
lease.  Final segment insertion and the ``succeeded`` state transition commit
in one transaction.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
import os
import shutil
import subprocess
import tempfile
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Optional

import httpx
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from .collector.config import BACKGROUND_TASK_INTERVAL, IMMUTABILITY_THRESHOLD
from .database import async_session_local
from .models import (
    DEFERRED_TRANSCRIPTION_SOURCE,
    MediaFile,
    Meeting,
    Recording,
    Transcription,
)
from .recording_finalizer import finalize_recording_master
from .recordings import get_recording_spool
from .storage import StorageClient, create_storage_client

logger = logging.getLogger("meeting_api.deferred_transcription")


STATE_KEY = "deferred_transcription"
SOURCE_MARKER = DEFERRED_TRANSCRIPTION_SOURCE

STATUS_PENDING = "pending"
STATUS_RUNNING = "running"
STATUS_RETRYABLE = "retryable"
STATUS_PERMANENT = "permanent"
STATUS_SUCCEEDED = "succeeded"

ACTIVE_STATUSES = {STATUS_PENDING, STATUS_RUNNING, STATUS_RETRYABLE}
TERMINAL_MEETING_STATUSES = {"completed", "failed"}


def _int_env(name: str, default: int, minimum: int = 1) -> int:
    try:
        return max(minimum, int(os.getenv(name, str(default))))
    except (TypeError, ValueError):
        return default


def _float_env(name: str, default: float, minimum: float = 0.0) -> float:
    try:
        return max(minimum, float(os.getenv(name, str(default))))
    except (TypeError, ValueError):
        return default


MAX_ATTEMPTS = _int_env("DEFERRED_TRANSCRIPTION_MAX_ATTEMPTS", 8)
RETRY_BASE_SECONDS = _float_env("DEFERRED_TRANSCRIPTION_RETRY_BASE_SECONDS", 60.0)
RETRY_MAX_SECONDS = _float_env("DEFERRED_TRANSCRIPTION_RETRY_MAX_SECONDS", 3600.0)
LEASE_SECONDS = _float_env("DEFERRED_TRANSCRIPTION_LEASE_SECONDS", 900.0, 60.0)
ASR_TIMEOUT_SECONDS = _float_env(
    "DEFERRED_TRANSCRIPTION_ASR_TIMEOUT_SECONDS", 120.0, 1.0
)
CONVERSION_TIMEOUT_SECONDS = _float_env(
    "DEFERRED_TRANSCRIPTION_CONVERSION_TIMEOUT_SECONDS", 120.0, 1.0
)
SWEEP_BATCH_SIZE = _int_env("DEFERRED_TRANSCRIPTION_SWEEP_BATCH_SIZE", 10)
COLLECTOR_DRAIN_FLOOR_SECONDS = float(
    IMMUTABILITY_THRESHOLD + (2 * BACKGROUND_TASK_INTERVAL)
)
INITIAL_GRACE_SECONDS = _float_env(
    "DEFERRED_TRANSCRIPTION_INITIAL_GRACE_SECONDS",
    max(60.0, COLLECTOR_DRAIN_FLOOR_SECONDS),
    COLLECTOR_DRAIN_FLOOR_SECONDS,
)


_sweep_last_run_at: Optional[str] = None
_sweep_last_result: dict[str, int] = {}


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(value: Optional[datetime] = None) -> str:
    return (value or _now()).isoformat()


def _parse_time(value: Any) -> Optional[datetime]:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _as_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "on"}
    return bool(value)


@dataclass(frozen=True)
class DeferredTranscriptionResult:
    meeting_id: int
    status: str
    outcome: str
    segment_count: int = 0
    attempts: int = 0
    next_attempt_at: Optional[str] = None
    detail_code: Optional[str] = None


@dataclass(frozen=True)
class DeferredClaim:
    meeting_id: int
    token: str
    attempt: int
    requested_language: Optional[str]


@dataclass(frozen=True)
class RecordingMedia:
    storage_path: str
    storage_backend: str
    media_format: str
    media_type: str
    session_uid: Optional[str]
    speaker_events: list[dict[str, Any]]


@dataclass(frozen=True)
class PreparedSegment:
    start: float
    end: float
    text: str
    speaker: Optional[str]
    language: str
    segment_id: str


@dataclass(frozen=True)
class PreparedBatch:
    segments: list[PreparedSegment]
    language: str
    session_uid: Optional[str]
    recording_storage_path: str


class DeferredTranscriptionError(RuntimeError):
    """A safely classified attempt failure.

    ``code`` is deliberately low-cardinality and safe to persist/log.  Raw
    HTTP bodies, transcript text, media bytes, URLs, and credentials never
    become exception messages or durable job metadata.
    """

    def __init__(self, code: str, *, retryable: bool) -> None:
        super().__init__(code)
        self.code = code
        self.retryable = retryable


def _state_for(meeting: Meeting) -> dict[str, Any]:
    data = meeting.data if isinstance(meeting.data, dict) else {}
    state = data.get(STATE_KEY)
    return dict(state) if isinstance(state, dict) else {}


def _set_state(meeting: Meeting, state: dict[str, Any]) -> None:
    data = dict(meeting.data or {})
    data[STATE_KEY] = dict(state)
    meeting.data = data


def _state_result(
    meeting_id: int,
    state: dict[str, Any],
    *,
    outcome: Optional[str] = None,
) -> DeferredTranscriptionResult:
    return DeferredTranscriptionResult(
        meeting_id=meeting_id,
        status=str(state.get("status") or STATUS_PENDING),
        outcome=outcome
        or str(state.get("outcome") or state.get("status") or "pending"),
        segment_count=int(state.get("segment_count") or 0),
        attempts=int(state.get("attempts") or 0),
        next_attempt_at=state.get("next_attempt_at"),
        detail_code=state.get("last_error_code"),
    )


def _succeeded_outcome(state: dict[str, Any]) -> str:
    return (
        "existing_transcript"
        if state.get("outcome") == "skipped_existing_transcript"
        else "already_succeeded"
    )


async def _transcript_count(db: AsyncSession, meeting_id: int) -> int:
    value = (
        await db.execute(
            select(func.count(Transcription.id)).where(
                Transcription.meeting_id == meeting_id
            )
        )
    ).scalar()
    return int(value or 0)


async def _ensure_pending(
    meeting_id: int,
    *,
    trigger: str,
    requested_language: Optional[str],
    expected_user_id: Optional[int],
    session_factory: Callable[[], AsyncSession],
) -> DeferredTranscriptionResult:
    """Durably enqueue an eligible zero-output meeting before doing work."""
    async with session_factory() as db:
        try:
            stmt = select(Meeting).where(Meeting.id == meeting_id)
            if expected_user_id is not None:
                stmt = stmt.where(Meeting.user_id == expected_user_id)
            meeting = (await db.execute(stmt.with_for_update())).scalars().first()
            if meeting is None:
                return DeferredTranscriptionResult(meeting_id, "not_found", "not_found")

            state = _state_for(meeting)
            if state.get("status") == STATUS_SUCCEEDED:
                return _state_result(
                    meeting_id, state, outcome=_succeeded_outcome(state)
                )

            existing_count = await _transcript_count(db, meeting_id)
            if existing_count > 0:
                now_iso = _iso()
                state.update(
                    {
                        "version": 1,
                        "source": SOURCE_MARKER,
                        "status": STATUS_SUCCEEDED,
                        "outcome": "skipped_existing_transcript",
                        "attempts": int(state.get("attempts") or 0),
                        "max_attempts": MAX_ATTEMPTS,
                        "segment_count": 0,
                        "existing_segment_count": existing_count,
                        "completed_at": now_iso,
                        "updated_at": now_iso,
                        "lease_expires_at": None,
                        "claim_token": None,
                    }
                )
                _set_state(meeting, state)
                await db.commit()
                return DeferredTranscriptionResult(
                    meeting_id=meeting_id,
                    status="skipped",
                    outcome="existing_transcript",
                    segment_count=existing_count,
                    attempts=int(state.get("attempts") or 0),
                )

            if meeting.status not in TERMINAL_MEETING_STATUSES:
                return DeferredTranscriptionResult(
                    meeting_id,
                    "ineligible",
                    "meeting_not_terminal",
                    detail_code="meeting_not_terminal",
                )
            if not _as_bool((meeting.data or {}).get("transcribe_enabled")):
                return DeferredTranscriptionResult(
                    meeting_id,
                    "ineligible",
                    "transcription_disabled",
                    detail_code="transcription_disabled",
                )

            if state:
                if (
                    requested_language
                    and not state.get("requested_language")
                    and int(state.get("attempts") or 0) == 0
                ):
                    state["requested_language"] = requested_language
                    state["updated_at"] = _iso()
                    _set_state(meeting, state)
                    await db.commit()
                return _state_result(meeting_id, state)

            now = _now()
            now_iso = _iso(now)
            collector_grace_until = now + timedelta(seconds=INITIAL_GRACE_SECONDS)
            state = {
                "version": 1,
                "source": SOURCE_MARKER,
                "status": STATUS_PENDING,
                "outcome": STATUS_PENDING,
                "attempts": 0,
                "max_attempts": MAX_ATTEMPTS,
                "enqueued_at": now_iso,
                "updated_at": now_iso,
                # The collector only persists a live segment after its
                # immutability window.  This durable barrier gives it at least
                # one full post-window pass before deferred ASR may claim the
                # meeting.  If the collector is unavailable, its late segment
                # is subsequently moved to the no-loss quarantine instead of
                # being mixed into the deferred final timeline.
                "collector_grace_until": _iso(collector_grace_until),
                "next_attempt_at": _iso(collector_grace_until),
                "last_trigger": trigger,
                "requested_language": requested_language,
                "lease_expires_at": None,
                "claim_token": None,
            }
            _set_state(meeting, state)
            await db.commit()
            return _state_result(meeting_id, state, outcome="enqueued")
        except Exception:
            await db.rollback()
            raise


async def _claim_pending(
    meeting_id: int,
    *,
    trigger: str,
    session_factory: Callable[[], AsyncSession],
) -> DeferredClaim | DeferredTranscriptionResult:
    """Claim one job under a PostgreSQL row lock and durable lease."""
    async with session_factory() as db:
        try:
            meeting = (
                (
                    await db.execute(
                        select(Meeting)
                        .where(Meeting.id == meeting_id)
                        .with_for_update()
                    )
                )
                .scalars()
                .first()
            )
            if meeting is None:
                return DeferredTranscriptionResult(meeting_id, "not_found", "not_found")

            state = _state_for(meeting)
            if not state:
                return DeferredTranscriptionResult(
                    meeting_id,
                    "ineligible",
                    "not_enqueued",
                    detail_code="not_enqueued",
                )
            if state.get("status") == STATUS_SUCCEEDED:
                return _state_result(
                    meeting_id, state, outcome=_succeeded_outcome(state)
                )

            existing_count = await _transcript_count(db, meeting_id)
            if existing_count > 0:
                now_iso = _iso()
                state.update(
                    {
                        "status": STATUS_SUCCEEDED,
                        "outcome": "skipped_existing_transcript",
                        "segment_count": 0,
                        "existing_segment_count": existing_count,
                        "completed_at": now_iso,
                        "updated_at": now_iso,
                        "lease_expires_at": None,
                        "claim_token": None,
                    }
                )
                _set_state(meeting, state)
                await db.commit()
                return DeferredTranscriptionResult(
                    meeting_id,
                    "skipped",
                    "existing_transcript",
                    segment_count=existing_count,
                    attempts=int(state.get("attempts") or 0),
                )

            if state.get("status") == STATUS_PERMANENT:
                return _state_result(meeting_id, state)

            now = _now()
            if state.get("status") == STATUS_RUNNING:
                lease_expires_at = _parse_time(state.get("lease_expires_at"))
                if lease_expires_at is not None and lease_expires_at > now:
                    return _state_result(meeting_id, state, outcome="already_running")
                state["last_error_code"] = "lease_expired"
                state["last_error_type"] = "LeaseExpired"

            next_attempt_at = _parse_time(state.get("next_attempt_at"))
            if (
                state.get("status") in {STATUS_PENDING, STATUS_RETRYABLE}
                and next_attempt_at is not None
                and next_attempt_at > now
            ):
                return _state_result(meeting_id, state, outcome="not_due")

            attempts = int(state.get("attempts") or 0)
            if attempts >= MAX_ATTEMPTS:
                now_iso = _iso(now)
                state.update(
                    {
                        "status": STATUS_PERMANENT,
                        "outcome": "retry_budget_exhausted",
                        "last_error_code": "retry_budget_exhausted",
                        "exhausted": True,
                        "completed_at": now_iso,
                        "updated_at": now_iso,
                        "lease_expires_at": None,
                        "claim_token": None,
                    }
                )
                _set_state(meeting, state)
                await db.commit()
                return _state_result(meeting_id, state)

            token = uuid.uuid4().hex
            attempt = attempts + 1
            state.update(
                {
                    "status": STATUS_RUNNING,
                    "outcome": STATUS_RUNNING,
                    "attempts": attempt,
                    "max_attempts": MAX_ATTEMPTS,
                    "last_trigger": trigger,
                    "last_attempt_started_at": _iso(now),
                    "updated_at": _iso(now),
                    "lease_expires_at": _iso(now + timedelta(seconds=LEASE_SECONDS)),
                    "claim_token": token,
                    "next_attempt_at": None,
                    "exhausted": False,
                }
            )
            _set_state(meeting, state)
            await db.commit()
            return DeferredClaim(
                meeting_id=meeting_id,
                token=token,
                attempt=attempt,
                requested_language=state.get("requested_language"),
            )
        except Exception:
            await db.rollback()
            raise


def _retry_delay(attempt: int) -> float:
    exponent = max(0, min(attempt - 1, 30))
    return min(RETRY_MAX_SECONDS, RETRY_BASE_SECONDS * (2**exponent))


async def _record_failure(
    claim: DeferredClaim,
    failure: DeferredTranscriptionError,
    *,
    error_type: str,
    session_factory: Callable[[], AsyncSession],
) -> DeferredTranscriptionResult:
    async with session_factory() as db:
        try:
            meeting = (
                (
                    await db.execute(
                        select(Meeting)
                        .where(Meeting.id == claim.meeting_id)
                        .with_for_update()
                    )
                )
                .scalars()
                .first()
            )
            if meeting is None:
                return DeferredTranscriptionResult(
                    claim.meeting_id, "not_found", "not_found"
                )
            state = _state_for(meeting)
            if state.get("status") == STATUS_SUCCEEDED:
                return _state_result(
                    claim.meeting_id, state, outcome=_succeeded_outcome(state)
                )
            if (
                state.get("status") != STATUS_RUNNING
                or state.get("claim_token") != claim.token
            ):
                return _state_result(
                    claim.meeting_id, state, outcome="claim_superseded"
                )

            now = _now()
            attempts = int(state.get("attempts") or claim.attempt)
            exhausted = failure.retryable and attempts >= MAX_ATTEMPTS
            permanent = not failure.retryable or exhausted
            state.update(
                {
                    "status": STATUS_PERMANENT if permanent else STATUS_RETRYABLE,
                    "outcome": (
                        "retry_budget_exhausted" if exhausted else failure.code
                    ),
                    "last_error_code": (
                        "retry_budget_exhausted" if exhausted else failure.code
                    ),
                    "last_error_type": error_type[:120],
                    "last_attempt_finished_at": _iso(now),
                    "updated_at": _iso(now),
                    "lease_expires_at": None,
                    "claim_token": None,
                    "exhausted": exhausted,
                    "next_attempt_at": (
                        None
                        if permanent
                        else _iso(now + timedelta(seconds=_retry_delay(attempts)))
                    ),
                }
            )
            if permanent:
                state["completed_at"] = _iso(now)
            _set_state(meeting, state)
            await db.commit()
            logger.log(
                logging.ERROR if permanent else logging.WARNING,
                "Deferred transcription attempt classified: meeting_id=%s "
                "attempt=%s status=%s code=%s error_type=%s",
                claim.meeting_id,
                attempts,
                state["status"],
                state["last_error_code"],
                error_type,
            )
            return _state_result(claim.meeting_id, state)
        except Exception:
            await db.rollback()
            raise


def _is_master_path(storage_path: str) -> bool:
    name = storage_path.rsplit("/", 1)[-1].lower()
    return name.startswith("master.") and len(name.rsplit(".", 1)) == 2


async def _completed_recording_media(
    meeting_id: int,
    *,
    session_factory: Callable[[], AsyncSession],
) -> list[RecordingMedia]:
    """Return completed audio/video master candidates, audio first."""
    async with session_factory() as db:
        meeting = await db.get(Meeting, meeting_id)
        if meeting is None:
            raise DeferredTranscriptionError("meeting_missing", retryable=False)

        speaker_events = [
            dict(item)
            for item in ((meeting.data or {}).get("speaker_events") or [])
            if isinstance(item, dict)
        ]
        candidates: list[RecordingMedia] = []
        completed_recording_seen = False

        recordings = (
            (
                await db.execute(
                    select(Recording).where(
                        Recording.meeting_id == meeting_id,
                        Recording.status == "completed",
                    )
                )
            )
            .scalars()
            .all()
        )
        for recording in recordings:
            completed_recording_seen = True
            media_files = (
                (
                    await db.execute(
                        select(MediaFile).where(
                            MediaFile.recording_id == recording.id,
                            MediaFile.type.in_(("audio", "video")),
                        )
                    )
                )
                .scalars()
                .all()
            )
            for media_file in media_files:
                if media_file.storage_path and _is_master_path(media_file.storage_path):
                    candidates.append(
                        RecordingMedia(
                            storage_path=media_file.storage_path,
                            storage_backend=media_file.storage_backend or "minio",
                            media_format=(media_file.format or "").lower(),
                            media_type=media_file.type,
                            session_uid=recording.session_uid,
                            speaker_events=speaker_events,
                        )
                    )

        raw_recordings = (meeting.data or {}).get("recordings") or []
        for recording in raw_recordings if isinstance(raw_recordings, list) else []:
            if (
                not isinstance(recording, dict)
                or recording.get("status") != "completed"
            ):
                continue
            completed_recording_seen = True
            for media_file in recording.get("media_files") or []:
                if not isinstance(media_file, dict):
                    continue
                storage_path = str(media_file.get("storage_path") or "")
                media_type = str(media_file.get("type") or "")
                if media_type not in {"audio", "video"} or not _is_master_path(
                    storage_path
                ):
                    continue
                candidates.append(
                    RecordingMedia(
                        storage_path=storage_path,
                        storage_backend=str(
                            media_file.get("storage_backend") or "minio"
                        ),
                        media_format=str(media_file.get("format") or "").lower(),
                        media_type=media_type,
                        session_uid=recording.get("session_uid"),
                        speaker_events=speaker_events,
                    )
                )

        if not candidates:
            raise DeferredTranscriptionError(
                "recording_master_missing"
                if completed_recording_seen
                else "completed_recording_missing",
                retryable=True,
            )

        # Keep deterministic preference/order and collapse dual-mode duplicates.
        unique: dict[tuple[str, str], RecordingMedia] = {}
        for candidate in candidates:
            unique[(candidate.storage_backend, candidate.storage_path)] = candidate
        return sorted(
            unique.values(),
            key=lambda item: (
                0 if item.media_type == "audio" else 1,
                item.storage_path,
            ),
        )


def _convert_to_wav(media_bytes: bytes, media_format: str) -> bytes:
    """Convert a temporary copy and always remove it in ``finally``."""
    if not media_bytes:
        raise DeferredTranscriptionError("invalid_media", retryable=False)
    media_format = media_format.lower().lstrip(".")
    supported = {"wav", "webm", "opus", "ogg", "mp4", "m4a", "mp3"}
    if media_format not in supported:
        raise DeferredTranscriptionError("invalid_media_format", retryable=False)
    if media_format == "wav":
        if len(media_bytes) < 12 or not (
            media_bytes.startswith(b"RIFF") and media_bytes[8:12] == b"WAVE"
        ):
            raise DeferredTranscriptionError("invalid_media", retryable=False)
        return media_bytes

    temp_dir = tempfile.mkdtemp(prefix="vexa-deferred-")
    try:
        source_path = Path(temp_dir) / f"source.{media_format}"
        output_path = Path(temp_dir) / "converted.wav"
        source_path.write_bytes(media_bytes)
        try:
            completed = subprocess.run(
                [
                    "ffmpeg",
                    "-nostdin",
                    "-loglevel",
                    "error",
                    "-i",
                    str(source_path),
                    "-ar",
                    "16000",
                    "-ac",
                    "1",
                    "-f",
                    "wav",
                    str(output_path),
                    "-y",
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=CONVERSION_TIMEOUT_SECONDS,
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            raise DeferredTranscriptionError(
                "media_conversion_timeout", retryable=True
            ) from exc
        except OSError as exc:
            raise DeferredTranscriptionError(
                "media_converter_unavailable", retryable=True
            ) from exc
        if completed.returncode != 0 or not output_path.exists():
            raise DeferredTranscriptionError("invalid_media", retryable=False)
        converted = output_path.read_bytes()
        if not converted:
            raise DeferredTranscriptionError("invalid_media", retryable=False)
        return converted
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)


def _map_speakers(
    speaker_events: list[dict[str, Any]],
    segments: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Map durable speaking ranges to validated ASR segment timestamps."""
    ranges: list[tuple[str, float, float]] = []
    active: dict[str, float] = {}
    for event in sorted(
        speaker_events,
        key=lambda item: float(item.get("relative_timestamp_ms") or 0),
    ):
        name = str(event.get("participant_name") or "Unknown")[:255]
        try:
            timestamp = float(event.get("relative_timestamp_ms") or 0) / 1000.0
        except (TypeError, ValueError, OverflowError):
            continue
        event_type = str(event.get("event_type") or "")
        if event_type in {"SPEAKER_START", "speaking_start"}:
            active[name] = timestamp
        elif event_type in {"SPEAKER_END", "speaking_stop"} and name in active:
            ranges.append((name, active.pop(name), timestamp))
    for name, start in active.items():
        ranges.append((name, start, float("inf")))

    mapped: list[dict[str, Any]] = []
    for original in segments:
        segment = dict(original)
        best_speaker = str(segment.get("speaker") or "Unknown")[:255]
        best_overlap = 0.0
        for speaker, range_start, range_end in ranges:
            overlap = max(
                0.0,
                min(float(segment["end"]), range_end)
                - max(float(segment["start"]), range_start),
            )
            if overlap > best_overlap:
                best_overlap = overlap
                best_speaker = speaker
        segment["speaker"] = best_speaker
        mapped.append(segment)
    return mapped


def _segment_id(
    meeting_id: int,
    index: int,
    *,
    start: float,
    end: float,
    text_value: str,
    speaker: Optional[str],
    language: str,
    session_uid: Optional[str],
) -> str:
    canonical = json.dumps(
        {
            "meeting_id": meeting_id,
            "index": index,
            "start": format(start, ".6f"),
            "end": format(end, ".6f"),
            "text": text_value,
            "speaker": speaker,
            "language": language,
            "session_uid": session_uid,
            "source": SOURCE_MARKER,
        },
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    digest = hashlib.sha256(canonical).hexdigest()[:24]
    return f"deferred-final:v1:{index:06d}:{digest}"


def _prepare_segments(
    meeting_id: int,
    response_payload: Any,
    *,
    requested_language: Optional[str],
    session_uid: Optional[str],
    speaker_events: list[dict[str, Any]],
    recording_storage_path: str,
) -> PreparedBatch:
    if not isinstance(response_payload, dict):
        raise DeferredTranscriptionError("invalid_asr_response", retryable=True)
    raw_segments = response_payload.get("segments")
    if not isinstance(raw_segments, list):
        raise DeferredTranscriptionError("invalid_asr_response", retryable=True)
    if not raw_segments:
        raise DeferredTranscriptionError("asr_zero_segments", retryable=True)

    detected_language = (
        response_payload.get("language") or requested_language or "unknown"
    )
    if not isinstance(detected_language, str):
        raise DeferredTranscriptionError("invalid_asr_response", retryable=True)
    detected_language = detected_language.strip() or "unknown"
    if len(detected_language) > 10:
        raise DeferredTranscriptionError("invalid_asr_response", retryable=True)

    validated: list[dict[str, Any]] = []
    for raw in raw_segments:
        if not isinstance(raw, dict):
            raise DeferredTranscriptionError("invalid_asr_segment", retryable=True)
        start_raw = raw.get("start")
        end_raw = raw.get("end")
        if (
            isinstance(start_raw, bool)
            or isinstance(end_raw, bool)
            or not isinstance(start_raw, (int, float, str))
            or not isinstance(end_raw, (int, float, str))
        ):
            raise DeferredTranscriptionError("invalid_asr_segment", retryable=True)
        try:
            start = float(start_raw)
            end = float(end_raw)
        except (TypeError, ValueError, OverflowError) as exc:
            raise DeferredTranscriptionError(
                "invalid_asr_segment", retryable=True
            ) from exc
        text_value = raw.get("text")
        if (
            not math.isfinite(start)
            or not math.isfinite(end)
            or start < 0
            or end <= start
            or not isinstance(text_value, str)
            or not text_value.strip()
        ):
            raise DeferredTranscriptionError("invalid_asr_segment", retryable=True)
        speaker_value = raw.get("speaker")
        speaker = (
            str(speaker_value).strip()[:255]
            if speaker_value is not None and str(speaker_value).strip()
            else None
        )
        validated.append(
            {
                "start": start,
                "end": end,
                "text": text_value.strip(),
                "speaker": speaker,
            }
        )

    if speaker_events:
        validated = _map_speakers(speaker_events, validated)

    prepared: list[PreparedSegment] = []
    for index, segment in enumerate(validated):
        speaker = segment.get("speaker")
        prepared.append(
            PreparedSegment(
                start=float(segment["start"]),
                end=float(segment["end"]),
                text=str(segment["text"]),
                speaker=str(speaker)[:255] if speaker else None,
                language=detected_language,
                segment_id=_segment_id(
                    meeting_id,
                    index,
                    start=float(segment["start"]),
                    end=float(segment["end"]),
                    text_value=str(segment["text"]),
                    speaker=str(speaker)[:255] if speaker else None,
                    language=detected_language,
                    session_uid=session_uid,
                ),
            )
        )

    if not prepared:
        raise DeferredTranscriptionError("asr_zero_segments", retryable=True)
    return PreparedBatch(
        segments=prepared,
        language=detected_language,
        session_uid=session_uid,
        recording_storage_path=recording_storage_path,
    )


async def _request_asr(
    audio_data: bytes,
    *,
    requested_language: Optional[str],
    client_factory: Optional[Callable[[], Any]] = None,
) -> Any:
    transcription_url = os.getenv("TRANSCRIPTION_SERVICE_URL", "").strip()
    if not transcription_url:
        raise DeferredTranscriptionError(
            "transcription_service_unconfigured", retryable=True
        )
    token = os.getenv("TRANSCRIPTION_SERVICE_TOKEN", "")
    form_data = {"model": os.getenv("DEFERRED_TRANSCRIPTION_MODEL", "large-v3-turbo")}
    if requested_language:
        form_data["language"] = requested_language
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    files = {"file": ("recording.wav", audio_data, "audio/wav")}

    try:
        client_context = (
            client_factory()
            if client_factory is not None
            else httpx.AsyncClient(timeout=ASR_TIMEOUT_SECONDS)
        )
        async with client_context as client:
            response = await client.post(
                transcription_url,
                files=files,
                data=form_data,
                headers=headers,
            )
    except (httpx.TimeoutException, httpx.RequestError) as exc:
        raise DeferredTranscriptionError("asr_unavailable", retryable=True) from exc

    status_code = response.status_code
    if status_code in {408, 429} or 500 <= status_code < 600:
        raise DeferredTranscriptionError(f"asr_http_{status_code}", retryable=True)
    if 400 <= status_code < 500:
        raise DeferredTranscriptionError(f"asr_http_{status_code}", retryable=False)
    if status_code != 200:
        raise DeferredTranscriptionError("invalid_asr_status", retryable=False)
    try:
        return response.json()
    except (ValueError, json.JSONDecodeError) as exc:
        raise DeferredTranscriptionError(
            "invalid_asr_response", retryable=True
        ) from exc


async def _prepare_batch(
    claim: DeferredClaim,
    *,
    session_factory: Callable[[], AsyncSession],
    storage_factory: Callable[[Optional[str]], StorageClient],
    client_factory: Optional[Callable[[], Any]],
    finalize_master: Callable[[int, AsyncSession], Any],
) -> PreparedBatch:
    spool = get_recording_spool()
    if await asyncio.to_thread(spool.has_pending_for_meeting, claim.meeting_id):
        raise DeferredTranscriptionError("recording_spooling", retryable=True)

    # The exit callback normally ran this already.  Re-running after the spool
    # clears is necessary when the final chunk materialized only after exit.
    try:
        async with session_factory() as db:
            await finalize_master(claim.meeting_id, db)
    except ValueError as exc:
        raise DeferredTranscriptionError("invalid_media", retryable=False) from exc
    except DeferredTranscriptionError:
        raise
    except Exception as exc:
        raise DeferredTranscriptionError(
            "recording_finalization_unavailable", retryable=True
        ) from exc

    candidates = await _completed_recording_media(
        claim.meeting_id, session_factory=session_factory
    )
    chosen: Optional[RecordingMedia] = None
    media_bytes: Optional[bytes] = None
    storage_error_seen = False
    for candidate in candidates:
        try:
            storage = storage_factory(candidate.storage_backend)
            exists = await asyncio.to_thread(
                storage.file_exists, candidate.storage_path
            )
            if not exists:
                continue
            media_bytes = await asyncio.to_thread(
                storage.download_file, candidate.storage_path
            )
            chosen = candidate
            break
        except Exception:
            storage_error_seen = True
    if chosen is None or media_bytes is None:
        raise DeferredTranscriptionError(
            "recording_storage_unavailable"
            if storage_error_seen
            else "recording_master_object_missing",
            retryable=True,
        )

    audio_data = await asyncio.to_thread(
        _convert_to_wav, media_bytes, chosen.media_format
    )
    response_payload = await _request_asr(
        audio_data,
        requested_language=claim.requested_language,
        client_factory=client_factory,
    )
    return _prepare_segments(
        claim.meeting_id,
        response_payload,
        requested_language=claim.requested_language,
        session_uid=chosen.session_uid,
        speaker_events=chosen.speaker_events,
        recording_storage_path=chosen.storage_path,
    )


async def _persist_success(
    claim: DeferredClaim,
    batch: PreparedBatch,
    *,
    session_factory: Callable[[], AsyncSession],
) -> DeferredTranscriptionResult:
    """Atomically insert the complete batch and mark the job succeeded."""
    if not batch.segments:
        raise DeferredTranscriptionError("asr_zero_segments", retryable=True)
    async with session_factory() as db:
        try:
            # FOR UPDATE also blocks another compliant deferred writer.  The
            # FK check taken by a concurrent live Transcription insert must
            # wait on this parent-row lock, so the count remains a no-mixing
            # guard through commit.
            meeting = (
                (
                    await db.execute(
                        select(Meeting)
                        .where(Meeting.id == claim.meeting_id)
                        .with_for_update()
                    )
                )
                .scalars()
                .first()
            )
            if meeting is None:
                raise DeferredTranscriptionError("meeting_missing", retryable=False)
            state = _state_for(meeting)
            if state.get("status") == STATUS_SUCCEEDED:
                return _state_result(
                    claim.meeting_id, state, outcome=_succeeded_outcome(state)
                )
            if (
                state.get("status") != STATUS_RUNNING
                or state.get("claim_token") != claim.token
            ):
                return _state_result(
                    claim.meeting_id, state, outcome="claim_superseded"
                )

            existing_count = await _transcript_count(db, claim.meeting_id)
            if existing_count > 0:
                now_iso = _iso()
                state.update(
                    {
                        "status": STATUS_SUCCEEDED,
                        "outcome": "skipped_existing_transcript",
                        "segment_count": 0,
                        "existing_segment_count": existing_count,
                        "completed_at": now_iso,
                        "last_attempt_finished_at": now_iso,
                        "updated_at": now_iso,
                        "lease_expires_at": None,
                        "claim_token": None,
                    }
                )
                _set_state(meeting, state)
                await db.commit()
                return DeferredTranscriptionResult(
                    claim.meeting_id,
                    "skipped",
                    "existing_transcript",
                    segment_count=existing_count,
                    attempts=claim.attempt,
                )

            created_at = datetime.now(timezone.utc).replace(tzinfo=None)
            for segment in batch.segments:
                db.add(
                    Transcription(
                        meeting_id=claim.meeting_id,
                        start_time=segment.start,
                        end_time=segment.end,
                        text=segment.text,
                        speaker=segment.speaker,
                        language=segment.language,
                        session_uid=batch.session_uid,
                        segment_id=segment.segment_id,
                        created_at=created_at,
                    )
                )

            now_iso = _iso()
            state.update(
                {
                    "status": STATUS_SUCCEEDED,
                    "outcome": STATUS_SUCCEEDED,
                    "source": SOURCE_MARKER,
                    "segment_count": len(batch.segments),
                    "language": batch.language,
                    "session_uid": batch.session_uid,
                    "speaker_count": len(
                        {
                            segment.speaker
                            for segment in batch.segments
                            if segment.speaker
                        }
                    ),
                    "recording_storage_path": batch.recording_storage_path,
                    "completed_at": now_iso,
                    "last_attempt_finished_at": now_iso,
                    "updated_at": now_iso,
                    "next_attempt_at": None,
                    "lease_expires_at": None,
                    "claim_token": None,
                    "last_error_code": None,
                    "last_error_type": None,
                    "exhausted": False,
                }
            )
            data = dict(meeting.data or {})
            data[STATE_KEY] = state
            data["transcribed_at"] = now_iso
            data["transcription_source"] = SOURCE_MARKER
            meeting.data = data

            # Flush catches deterministic unique-key conflicts before commit;
            # both rows and state still belong to this one transaction.
            await db.flush()
            await db.commit()
            logger.info(
                "Deferred transcription succeeded: meeting_id=%s attempt=%s segments=%s",
                claim.meeting_id,
                claim.attempt,
                len(batch.segments),
            )
            return _state_result(claim.meeting_id, state)
        except Exception:
            await db.rollback()
            raise


async def request_deferred_transcription(
    meeting_id: int,
    *,
    trigger: str,
    requested_language: Optional[str] = None,
    expected_user_id: Optional[int] = None,
    session_factory: Callable[[], AsyncSession] = async_session_local,
    storage_factory: Callable[[Optional[str]], StorageClient] = create_storage_client,
    client_factory: Optional[Callable[[], Any]] = None,
    finalize_master: Optional[Callable[[int, AsyncSession], Any]] = None,
) -> DeferredTranscriptionResult:
    """Enqueue, claim, execute, and durably finish one recovery attempt."""
    pending_result = await _ensure_pending(
        meeting_id,
        trigger=trigger,
        requested_language=requested_language,
        expected_user_id=expected_user_id,
        session_factory=session_factory,
    )
    if pending_result.status not in ACTIVE_STATUSES:
        return pending_result

    claim_or_result = await _claim_pending(
        meeting_id, trigger=trigger, session_factory=session_factory
    )
    if isinstance(claim_or_result, DeferredTranscriptionResult):
        return claim_or_result
    claim = claim_or_result

    try:
        batch = await _prepare_batch(
            claim,
            session_factory=session_factory,
            storage_factory=storage_factory,
            client_factory=client_factory,
            finalize_master=finalize_master or finalize_recording_master,
        )
        return await _persist_success(claim, batch, session_factory=session_factory)
    except DeferredTranscriptionError as failure:
        return await _record_failure(
            claim,
            failure,
            error_type=type(failure).__name__,
            session_factory=session_factory,
        )
    except Exception as exc:
        # Unknown internal/storage/database failures remain retryable and
        # operator-visible without persisting raw exception text.
        return await _record_failure(
            claim,
            DeferredTranscriptionError("internal_error", retryable=True),
            error_type=type(exc).__name__,
            session_factory=session_factory,
        )


async def list_sweep_candidates(
    *,
    session_factory: Callable[[], AsyncSession] = async_session_local,
    now: Optional[datetime] = None,
    batch_size: int = SWEEP_BATCH_SIZE,
) -> list[int]:
    """Bounded scan for due jobs plus marked future pre-enqueue crash gaps."""
    now = now or _now()
    query = text(
        """
        SELECT id
        FROM meetings
        WHERE status IN ('completed', 'failed')
          AND COALESCE(data->>'transcribe_enabled', 'false') = 'true'
          AND (
            (
              data ? 'deferred_transcription'
              AND (
                (
                  data->'deferred_transcription'->>'status' IN ('pending', 'retryable')
                  AND (
                    NULLIF(data->'deferred_transcription'->>'next_attempt_at', '') IS NULL
                    OR (data->'deferred_transcription'->>'next_attempt_at')::timestamptz <= :now
                  )
                )
                OR (
                  data->'deferred_transcription'->>'status' = 'running'
                  AND (
                    NULLIF(data->'deferred_transcription'->>'lease_expires_at', '') IS NULL
                    OR (data->'deferred_transcription'->>'lease_expires_at')::timestamptz <= :now
                  )
                )
              )
            )
            OR (
              NOT (data ? 'deferred_transcription')
              AND COALESCE(
                data->>'deferred_transcription_recovery_enabled', 'false'
              ) = 'true'
            )
          )
        ORDER BY
          CASE WHEN data ? 'deferred_transcription' THEN 0 ELSE 1 END,
          updated_at ASC,
          id ASC
        LIMIT :batch_size
        """
    )
    async with session_factory() as db:
        rows = (
            await db.execute(
                query,
                {
                    "now": now,
                    "batch_size": max(1, batch_size),
                },
            )
        ).fetchall()
    return [int(row[0]) for row in rows]


def record_sweep_result(summary: dict[str, int]) -> None:
    global _sweep_last_run_at, _sweep_last_result
    _sweep_last_run_at = _iso()
    _sweep_last_result = dict(summary)


async def sweep_deferred_transcriptions_once(
    *,
    session_factory: Callable[[], AsyncSession] = async_session_local,
) -> dict[str, int]:
    candidates = await list_sweep_candidates(session_factory=session_factory)
    summary = {
        "examined": len(candidates),
        "succeeded": 0,
        "retryable": 0,
        "permanent": 0,
        "running": 0,
        "skipped": 0,
        "ineligible": 0,
    }
    for meeting_id in candidates:
        result = await request_deferred_transcription(
            meeting_id,
            trigger="sweep",
            session_factory=session_factory,
        )
        bucket = (
            result.status
            if result.status in summary
            else "running"
            if result.outcome in {"already_running", "claim_superseded", "not_due"}
            else "ineligible"
        )
        summary[bucket] += 1
    record_sweep_result(summary)
    return summary


def unavailable_health_payload() -> dict[str, Any]:
    return {
        "status": "degraded",
        "pending": None,
        "overdue": None,
        "exhausted": None,
        "permanent": None,
        "last_run_at": _sweep_last_run_at,
        "last_run_result": dict(_sweep_last_result),
        "max_attempts": MAX_ATTEMPTS,
        "sweep_batch_size": SWEEP_BATCH_SIZE,
    }


async def deferred_transcription_health(
    *,
    session_factory: Callable[[], AsyncSession] = async_session_local,
    now: Optional[datetime] = None,
) -> dict[str, Any]:
    now = now or _now()
    query = text(
        """
        WITH jobs AS (
          SELECT data->'deferred_transcription' AS job
          FROM meetings
          WHERE data ? 'deferred_transcription'
        )
        SELECT
          count(*) FILTER (
            WHERE job->>'status' IN ('pending', 'running', 'retryable')
          ) AS pending,
          count(*) FILTER (
            WHERE
              (
                job->>'status' IN ('pending', 'retryable')
                AND NULLIF(job->>'next_attempt_at', '') IS NOT NULL
                AND (job->>'next_attempt_at')::timestamptz <= :now
              )
              OR (
                job->>'status' = 'running'
                AND NULLIF(job->>'lease_expires_at', '') IS NOT NULL
                AND (job->>'lease_expires_at')::timestamptz <= :now
              )
          ) AS overdue,
          count(*) FILTER (
            WHERE job->>'status' = 'permanent'
              AND COALESCE((job->>'exhausted')::boolean, false)
          ) AS exhausted,
          count(*) FILTER (WHERE job->>'status' = 'permanent') AS permanent
        FROM jobs
        """
    )
    async with session_factory() as db:
        row = (await db.execute(query, {"now": now})).first()
    if row is None:
        pending = overdue = exhausted = permanent = 0
    else:
        mapping = getattr(row, "_mapping", None)
        if mapping is not None:
            pending = int(mapping["pending"] or 0)
            overdue = int(mapping["overdue"] or 0)
            exhausted = int(mapping["exhausted"] or 0)
            permanent = int(mapping["permanent"] or 0)
        else:
            pending, overdue, exhausted, permanent = [int(value or 0) for value in row]
    return {
        "status": "degraded" if overdue or exhausted or permanent else "ok",
        "pending": pending,
        "overdue": overdue,
        "exhausted": exhausted,
        "permanent": permanent,
        "last_run_at": _sweep_last_run_at,
        "last_run_result": dict(_sweep_last_result),
        "max_attempts": MAX_ATTEMPTS,
        "sweep_batch_size": SWEEP_BATCH_SIZE,
    }
