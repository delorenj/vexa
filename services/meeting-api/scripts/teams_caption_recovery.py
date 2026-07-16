#!/usr/bin/env python3
"""Conservative recovery for archived Microsoft Teams caption evidence.

PLAN is the default and never opens a database or Redis connection.  APPLY is
available only with an exact SHA256 confirmation for the verified archive
manifest.  PEL PLAN and PEL AUDIT are read-only; PEL APPLY mutates only
PostgreSQL and never writes to Redis.

This tool intentionally emits no caption text, speaker identity, meeting URL,
passcode, webhook value, token, or connection string.  Its public output is
limited to identifiers, counts, hashes, status words, and relative timing.
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import hashlib
import hmac
import json
import math
import os
import re
import stat
import sys
import tempfile
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping, NoReturn, Sequence


TOOL_NAME = "teams-caption-recovery"
TOOL_VERSION = "v2"
SEGMENT_PREFIX = "backfill:teams-caption:v1:"
CAPTION_SUBSYSTEM = "📝 TEAMS CAPTION"
DEFERRED_TRANSCRIPTION_SOURCE = "deferred_final_recording"
# The collector rejects durations below 1 ms. A 10 ms floor is the smallest
# deliberately conservative positive duration used only when the final
# recovered utterance has one timestamp and no defensible next boundary.
MIN_FINAL_DURATION_SECONDS = 0.010

_MANIFEST_LINE_RE = re.compile(r"^(?P<digest>[0-9a-f]{64})  (?P<name>[^\x00\r\n]+)$")
_CAPTION_MESSAGE_RE = re.compile(
    r'^"(?P<speaker>[^"\\\r\n]+)": (?P<text>\S(?:[^\r\n]*\S)?)$'
)
_UTC_TIMESTAMP_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?Z$")
_ARCHIVE_DB_TIMESTAMP_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3,6}(?:\+00:00)?$"
)
_SESSION_UID_RE = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-"
    r"[89ab][0-9a-f]{3}-[0-9a-f]{12}$",
    re.IGNORECASE,
)
_MESSAGE_ID_RE = re.compile(r"^\d+-\d+$")
_STORAGE_KEY_RE = re.compile(
    r"^recordings/(?P<user_id>[1-9]\d*)/(?P<recording_id>[1-9]\d*)/"
    r"(?P<session_uid>[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-"
    r"[89ab][0-9a-f]{3}-[0-9a-f]{12})/audio/"
    r"(?:\d{6}\.webm|master\.(?:webm|wav))$",
    re.IGNORECASE,
)
_BACKFILL_SEGMENT_RE = re.compile(
    r"^backfill:teams-caption:v1:(?P<meeting_id>[1-9]\d*):[0-9a-f]{64}$"
)


class RecoveryRefusal(RuntimeError):
    """A deliberately content-free safety refusal."""

    def __init__(self, code: str, *, meeting_id: int | None = None) -> None:
        self.code = code
        self.meeting_id = meeting_id
        super().__init__(code)

    def safe_dict(self) -> dict[str, Any]:
        result: dict[str, Any] = {"status": "REFUSED", "code": self.code}
        if self.meeting_id is not None:
            result["meeting_id"] = self.meeting_id
        return result


def _refuse(code: str, *, meeting_id: int | None = None) -> NoReturn:
    raise RecoveryRefusal(code, meeting_id=meeting_id)


@dataclass(frozen=True)
class VerifiedArchive:
    root: Path
    manifest_sha256: str
    entries: Mapping[str, Path]


@dataclass(frozen=True)
class ArchivedMeeting:
    meeting_id: int
    user_id: int
    platform: str
    platform_specific_id: str
    status: str
    start_time: datetime
    end_time: datetime
    created_at: datetime
    updated_at: datetime
    data: Mapping[str, Any]
    bot_logs: tuple[str, ...]
    bot_logs_truncated: bool

    def identity_payload(self) -> dict[str, Any]:
        return {
            "meeting_id": self.meeting_id,
            "user_id": self.user_id,
            "platform": self.platform,
            "platform_specific_id": self.platform_specific_id,
            "status": self.status,
            "start_time": _iso_utc(self.start_time),
            "end_time": _iso_utc(self.end_time),
            "created_at": _iso_utc(self.created_at),
            "updated_at": _iso_utc(self.updated_at),
            "data": self.data,
        }


@dataclass(frozen=True)
class ArchivedSession:
    row_id: int
    meeting_id: int
    session_uid: str
    session_start_time: datetime

    def identity_payload(self) -> dict[str, Any]:
        return {
            "id": self.row_id,
            "meeting_id": self.meeting_id,
            "session_uid": self.session_uid,
            "session_start_time": _iso_utc(self.session_start_time),
        }


@dataclass(frozen=True)
class CaptionRecord:
    timestamp: datetime
    speaker: str
    text: str
    log_index: int
    record_sha256: str
    logger_truncated: bool


@dataclass(frozen=True)
class UtteranceEvidence:
    start_timestamp: datetime
    last_update_timestamp: datetime
    speaker: str
    text: str
    record_hashes: tuple[str, ...]
    logger_truncated: bool


@dataclass(frozen=True)
class RecoveryCandidate:
    meeting_id: int
    session_uid: str
    segment_id: str
    start_time: float
    end_time: float
    text: str
    speaker: str
    language: str | None
    provenance_sha256: str
    logger_truncated: bool
    end_basis: str

    def safe_dict(self) -> dict[str, Any]:
        return {
            "segment_id": self.segment_id,
            "provenance_sha256": self.provenance_sha256,
            "start_time": self.start_time,
            "end_time": self.end_time,
            "logger_truncated": _presence(self.logger_truncated),
            "status": "NOT_CHECKED",
        }


@dataclass(frozen=True)
class MeetingRecoveryPlan:
    meeting: ArchivedMeeting
    session: ArchivedSession
    candidates: tuple[RecoveryCandidate, ...]
    candidate_set_sha256: str
    archive_identity_sha256: str
    caption_text_truncated: bool


@dataclass(frozen=True)
class RecoveryPlan:
    manifest_sha256: str
    meetings: tuple[MeetingRecoveryPlan, ...]
    candidate_set_sha256: str

    @property
    def candidates(self) -> tuple[RecoveryCandidate, ...]:
        return tuple(
            candidate
            for meeting_plan in self.meetings
            for candidate in meeting_plan.candidates
        )


@dataclass(frozen=True)
class ExistingTranscript:
    meeting_id: int
    start_time: float
    end_time: float
    text: str
    speaker: str | None
    language: str | None
    session_uid: str | None
    segment_id: str | None


@dataclass(frozen=True)
class InsertPlanningResult:
    missing: tuple[RecoveryCandidate, ...]
    present: tuple[RecoveryCandidate, ...]


@dataclass(frozen=True)
class PelEvidence:
    message_id: str
    meeting_id: int
    session_uid: str
    segment_id: str
    stream_fingerprint: str
    transcript_fingerprint: str
    stream_fields: Mapping[str, str]
    transcript_values: Mapping[str, Any]


@dataclass(frozen=True)
class PelRecoveryPlan:
    manifest_sha256: str
    stream: str
    group: str
    evidence: tuple[PelEvidence, ...]
    sessions: tuple[ArchivedSession, ...]
    expiration_by_message: Mapping[str, str]

    @property
    def archive_fingerprint_sha256(self) -> str:
        return _sha256_json(sorted(item.stream_fingerprint for item in self.evidence))

    @property
    def transcript_set_sha256(self) -> str:
        return _sha256_json(
            sorted(item.transcript_fingerprint for item in self.evidence)
        )


@dataclass(frozen=True)
class PelInsertPlanningResult:
    missing: tuple[PelEvidence, ...]
    present: tuple[PelEvidence, ...]


def _presence(value: bool) -> str:
    return "PRESENT" if value else "ABSENT"


def _canonical_json(value: Any) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _sha256_json(value: Any) -> str:
    return _sha256_bytes(_canonical_json(value))


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _b64url_encode(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).rstrip(b"=").decode("ascii")


def _b64url_decode(value: str, *, code: str) -> bytes:
    if not isinstance(value, str) or not value:
        _refuse(code)
    try:
        decoded = base64.b64decode(
            value + "=" * (-len(value) % 4),
            altchars=b"-_",
            validate=True,
        )
    except (ValueError, TypeError):
        _refuse(code)
    if not hmac.compare_digest(_b64url_encode(decoded), value):
        _refuse(code)
    return decoded


def _verify_pel_meeting_token(
    token: str,
    *,
    admin_secret: str,
    expected_meeting_id: int,
    now: datetime,
) -> str:
    """Return FRESH/EXPIRED after signature and immutable-claim validation."""

    if not isinstance(token, str) or not token or not admin_secret:
        _refuse("pel_token_shape_invalid", meeting_id=expected_meeting_id)
    parts = token.split(".")
    if len(parts) != 3:
        _refuse("pel_token_shape_invalid", meeting_id=expected_meeting_id)
    header_b64, payload_b64, signature_b64 = parts
    try:
        header = json.loads(_b64url_decode(header_b64, code="pel_token_shape_invalid"))
        claims = json.loads(_b64url_decode(payload_b64, code="pel_token_shape_invalid"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        _refuse("pel_token_shape_invalid", meeting_id=expected_meeting_id)
    if not isinstance(header, dict) or not isinstance(claims, dict):
        _refuse("pel_token_shape_invalid", meeting_id=expected_meeting_id)
    if header.get("alg") != "HS256" or header.get("typ") != "JWT":
        _refuse("pel_token_claims_invalid", meeting_id=expected_meeting_id)

    signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
    expected_signature = hmac.new(
        admin_secret.encode("utf-8"), signing_input, hashlib.sha256
    ).digest()
    actual_signature = _b64url_decode(signature_b64, code="pel_token_signature_invalid")
    if not hmac.compare_digest(expected_signature, actual_signature):
        _refuse("pel_token_signature_invalid", meeting_id=expected_meeting_id)

    if (
        claims.get("iss") != "meeting-api"
        or claims.get("aud") != "transcription-collector"
        or claims.get("scope") != "transcribe:write"
    ):
        _refuse("pel_token_claims_invalid", meeting_id=expected_meeting_id)
    claim_meeting_id = _positive_int_value(
        claims.get("meeting_id"), code="pel_token_claims_invalid"
    )
    if claim_meeting_id != expected_meeting_id:
        _refuse("pel_token_meeting_mismatch", meeting_id=expected_meeting_id)
    expires_at = claims.get("exp")
    if isinstance(expires_at, bool) or not isinstance(expires_at, int):
        _refuse("pel_token_claims_invalid", meeting_id=expected_meeting_id)
    now_epoch = int(now.astimezone(timezone.utc).timestamp())
    return "EXPIRED" if expires_at <= now_epoch else "FRESH"


def _parse_utc_timestamp(value: Any, *, code: str) -> datetime:
    if not isinstance(value, str) or not _UTC_TIMESTAMP_RE.fullmatch(value):
        _refuse(code)
    try:
        parsed = datetime.fromisoformat(value[:-1] + "+00:00")
    except ValueError:
        _refuse(code)
    return parsed.astimezone(timezone.utc)


def _parse_archive_db_timestamp(value: Any, *, code: str) -> datetime:
    if not isinstance(value, str) or not _ARCHIVE_DB_TIMESTAMP_RE.fullmatch(value):
        _refuse(code)
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        _refuse(code)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _coerce_db_timestamp(value: Any, *, code: str) -> datetime:
    if not isinstance(value, datetime):
        _refuse(code)
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _iso_utc(value: datetime) -> str:
    normalized = value.astimezone(timezone.utc)
    rendered = normalized.isoformat(timespec="microseconds")
    return rendered.replace("+00:00", "Z")


def verify_archive(archive_root: Path) -> VerifiedArchive:
    """Verify SHA256SUMS before any source artifact is parsed."""

    root = archive_root.expanduser()
    try:
        root_lstat = root.lstat()
    except OSError:
        _refuse("archive_unavailable")
    if stat.S_ISLNK(root_lstat.st_mode) or not stat.S_ISDIR(root_lstat.st_mode):
        _refuse("archive_not_private_directory")
    if stat.S_IMODE(root_lstat.st_mode) & 0o077:
        _refuse("archive_permissions_not_private")
    root = root.resolve()

    manifest_path = root / "SHA256SUMS"
    try:
        manifest_lstat = manifest_path.lstat()
        manifest_bytes = manifest_path.read_bytes()
    except OSError:
        _refuse("manifest_unavailable")
    if stat.S_ISLNK(manifest_lstat.st_mode) or not stat.S_ISREG(manifest_lstat.st_mode):
        _refuse("manifest_not_regular_file")
    if stat.S_IMODE(manifest_lstat.st_mode) & 0o077:
        _refuse("manifest_permissions_not_private")

    try:
        manifest_text = manifest_bytes.decode("utf-8")
    except UnicodeDecodeError:
        _refuse("manifest_not_utf8")

    entries: dict[str, Path] = {}
    for line in manifest_text.splitlines():
        match = _MANIFEST_LINE_RE.fullmatch(line)
        if match is None:
            _refuse("manifest_shape_invalid")
        name = match.group("name")
        if Path(name).name != name or name in entries:
            _refuse("manifest_path_invalid")
        candidate = root / name
        try:
            candidate_lstat = candidate.lstat()
        except OSError:
            _refuse("manifest_entry_missing")
        if stat.S_ISLNK(candidate_lstat.st_mode) or not stat.S_ISREG(
            candidate_lstat.st_mode
        ):
            _refuse("manifest_entry_not_regular")
        if stat.S_IMODE(candidate_lstat.st_mode) & 0o077:
            _refuse("archive_entry_permissions_not_private")
        actual = _sha256_file(candidate)
        if not hmac.compare_digest(actual, match.group("digest")):
            _refuse("manifest_mismatch")
        entries[name] = candidate

    meeting_files = [
        name
        for name in entries
        if name.startswith("meetings-") and name.endswith(".jsonl")
    ]
    session_files = [
        name
        for name in entries
        if name.startswith("sessions-") and name.endswith(".jsonl")
    ]
    required_fixed = {
        "minio-recordings-manifest.json",
        "redis-collector-pel.json",
    }
    if (
        len(entries) != 4
        or len(meeting_files) != 1
        or len(session_files) != 1
        or not required_fixed.issubset(entries)
    ):
        _refuse("archive_artifact_set_unexpected")

    return VerifiedArchive(
        root=root,
        manifest_sha256=_sha256_bytes(manifest_bytes),
        entries=entries,
    )


def _entry_by_prefix(archive: VerifiedArchive, prefix: str, suffix: str) -> Path:
    matches = [
        path
        for name, path in archive.entries.items()
        if name.startswith(prefix) and name.endswith(suffix)
    ]
    if len(matches) != 1:
        _refuse("archive_artifact_set_unexpected")
    return matches[0]


def _load_json(path: Path, *, code: str) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        _refuse(code)


def _load_jsonl(path: Path, *, code: str) -> list[Mapping[str, Any]]:
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError):
        _refuse(code)
    if not lines or any(not line.strip() for line in lines):
        _refuse(code)
    result: list[Mapping[str, Any]] = []
    for line in lines:
        try:
            value = json.loads(line)
        except json.JSONDecodeError:
            _refuse(code)
        if not isinstance(value, dict):
            _refuse(code)
        result.append(value)
    return result


def _required_int(row: Mapping[str, Any], key: str, *, code: str) -> int:
    value = row.get(key)
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        _refuse(code)
    return value


def _required_string(row: Mapping[str, Any], key: str, *, code: str) -> str:
    value = row.get(key)
    if not isinstance(value, str) or not value or value != value.strip():
        _refuse(code)
    if any(ord(character) < 0x20 for character in value):
        _refuse(code)
    return value


def load_archived_meetings(
    archive: VerifiedArchive,
    expected_meeting_ids: frozenset[int],
) -> dict[int, ArchivedMeeting]:
    rows = _load_jsonl(
        _entry_by_prefix(archive, "meetings-", ".jsonl"),
        code="meeting_archive_invalid",
    )
    meetings: dict[int, ArchivedMeeting] = {}
    for row in rows:
        meeting_id = _required_int(row, "meeting_id", code="meeting_identity_invalid")
        if meeting_id in meetings:
            _refuse("meeting_identity_duplicate", meeting_id=meeting_id)
        data = row.get("data")
        if not isinstance(data, dict):
            _refuse("meeting_data_invalid", meeting_id=meeting_id)
        bot_logs = data.get("bot_logs")
        bot_logs_truncated = data.get("bot_logs_truncated")
        if (
            not isinstance(bot_logs, list)
            or not bot_logs
            or any(not isinstance(value, str) for value in bot_logs)
            or not isinstance(bot_logs_truncated, bool)
        ):
            _refuse("bot_log_archive_invalid", meeting_id=meeting_id)
        meeting = ArchivedMeeting(
            meeting_id=meeting_id,
            user_id=_required_int(row, "user_id", code="meeting_identity_invalid"),
            platform=_required_string(row, "platform", code="meeting_identity_invalid"),
            platform_specific_id=_required_string(
                row, "platform_specific_id", code="meeting_identity_invalid"
            ),
            status=_required_string(row, "status", code="meeting_identity_invalid"),
            start_time=_parse_archive_db_timestamp(
                row.get("start_time"), code="meeting_timestamp_invalid"
            ),
            end_time=_parse_archive_db_timestamp(
                row.get("end_time"), code="meeting_timestamp_invalid"
            ),
            created_at=_parse_archive_db_timestamp(
                row.get("created_at"), code="meeting_timestamp_invalid"
            ),
            updated_at=_parse_archive_db_timestamp(
                row.get("updated_at"), code="meeting_timestamp_invalid"
            ),
            data=data,
            bot_logs=tuple(bot_logs),
            bot_logs_truncated=bot_logs_truncated,
        )
        if meeting.platform != "teams":
            _refuse("non_teams_meeting", meeting_id=meeting_id)
        meetings[meeting_id] = meeting

    if set(meetings) != set(expected_meeting_ids):
        _refuse("unexpected_meeting_ids")
    return meetings


def load_archived_sessions(
    archive: VerifiedArchive,
) -> tuple[ArchivedSession, ...]:
    rows = _load_jsonl(
        _entry_by_prefix(archive, "sessions-", ".jsonl"),
        code="session_archive_invalid",
    )
    sessions: list[ArchivedSession] = []
    seen_rows: set[int] = set()
    seen_identity: set[tuple[int, str]] = set()
    for row in rows:
        row_id = _required_int(row, "id", code="session_identity_invalid")
        meeting_id = _required_int(row, "meeting_id", code="session_identity_invalid")
        session_uid = _required_string(
            row, "session_uid", code="session_identity_invalid"
        )
        if not _SESSION_UID_RE.fullmatch(session_uid):
            _refuse("session_identity_invalid", meeting_id=meeting_id)
        if row_id in seen_rows or (meeting_id, session_uid) in seen_identity:
            _refuse("session_identity_duplicate", meeting_id=meeting_id)
        seen_rows.add(row_id)
        seen_identity.add((meeting_id, session_uid))
        sessions.append(
            ArchivedSession(
                row_id=row_id,
                meeting_id=meeting_id,
                session_uid=session_uid,
                session_start_time=_parse_archive_db_timestamp(
                    row.get("session_start_time"),
                    code="session_timestamp_invalid",
                ),
            )
        )
    return tuple(sessions)


def _sessions_by_meeting(
    sessions: Sequence[ArchivedSession], meeting_ids: Iterable[int]
) -> dict[int, ArchivedSession]:
    result: dict[int, ArchivedSession] = {}
    for meeting_id in meeting_ids:
        matches = [session for session in sessions if session.meeting_id == meeting_id]
        if len(matches) != 1:
            _refuse("missing_or_ambiguous_session_identity", meeting_id=meeting_id)
        result[meeting_id] = matches[0]
    return result


def validate_no_archived_recording_objects(
    archive: VerifiedArchive,
    target_sessions: Mapping[int, ArchivedSession],
) -> None:
    value = _load_json(
        archive.entries["minio-recordings-manifest.json"],
        code="minio_manifest_invalid",
    )
    if not isinstance(value, dict):
        _refuse("minio_manifest_invalid")
    objects = value.get("objects")
    object_count = value.get("object_count")
    if (
        not isinstance(objects, list)
        or isinstance(object_count, bool)
        or not isinstance(object_count, int)
        or object_count != len(objects)
    ):
        _refuse("minio_manifest_invalid")

    target_by_uid = {
        session.session_uid.lower(): meeting_id
        for meeting_id, session in target_sessions.items()
    }
    for item in objects:
        if not isinstance(item, dict):
            _refuse("minio_manifest_invalid")
        key = item.get("key")
        if not isinstance(key, str):
            _refuse("minio_manifest_invalid")
        match = _STORAGE_KEY_RE.fullmatch(key)
        if match is None:
            _refuse("minio_storage_shape_unproven")
        session_uid = match.group("session_uid").lower()
        if session_uid in target_by_uid:
            _refuse(
                "recording_object_present",
                meeting_id=target_by_uid[session_uid],
            )


def parse_caption_records(
    meeting: ArchivedMeeting, session: ArchivedSession
) -> tuple[CaptionRecord, ...]:
    records: list[CaptionRecord] = []
    previous_timestamp: datetime | None = None
    required_keys = {
        "ts",
        "level",
        "meeting_id",
        "session_uid",
        "platform",
        "subsystem",
        "msg",
    }
    for log_index, encoded in enumerate(meeting.bot_logs):
        try:
            record = json.loads(encoded)
        except json.JSONDecodeError:
            _refuse("bot_log_json_invalid", meeting_id=meeting.meeting_id)
        if not isinstance(record, dict):
            _refuse("bot_log_json_invalid", meeting_id=meeting.meeting_id)
        if record.get("subsystem") != CAPTION_SUBSYSTEM:
            continue
        if not required_keys.issubset(record):
            _refuse("caption_shape_unproven", meeting_id=meeting.meeting_id)
        if record.get("level") != "info":
            _refuse("caption_shape_unproven", meeting_id=meeting.meeting_id)
        if (
            record.get("meeting_id") != meeting.meeting_id
            or record.get("session_uid") != session.session_uid
            or record.get("platform") != meeting.platform
        ):
            _refuse("archived_log_identity_mismatch", meeting_id=meeting.meeting_id)
        message = record.get("msg")
        if not isinstance(message, str):
            _refuse("caption_shape_unproven", meeting_id=meeting.meeting_id)
        match = _CAPTION_MESSAGE_RE.fullmatch(message)
        if match is None:
            _refuse("caption_shape_unproven", meeting_id=meeting.meeting_id)
        speaker = match.group("speaker")
        text = match.group("text")
        if (
            speaker != speaker.strip()
            or text != text.strip()
            or len(speaker) > 255
            or len(text) > 83
            or any(ord(character) < 0x20 for character in speaker + text)
        ):
            _refuse("caption_shape_unproven", meeting_id=meeting.meeting_id)

        logger_truncated = len(text) == 83 and text.endswith("...")
        if text.endswith("...") and not logger_truncated:
            _refuse("caption_ellipsis_ambiguous", meeting_id=meeting.meeting_id)
        if logger_truncated:
            text = text[:80]
        timestamp = _parse_utc_timestamp(
            record.get("ts"), code="caption_timestamp_invalid"
        )
        if previous_timestamp is not None and timestamp <= previous_timestamp:
            _refuse("caption_timestamps_not_monotonic", meeting_id=meeting.meeting_id)
        previous_timestamp = timestamp
        records.append(
            CaptionRecord(
                timestamp=timestamp,
                speaker=speaker,
                text=text,
                log_index=log_index,
                record_sha256=_sha256_bytes(encoded.encode("utf-8")),
                logger_truncated=logger_truncated,
            )
        )
    if not records:
        _refuse("caption_evidence_absent", meeting_id=meeting.meeting_id)
    return tuple(records)


@dataclass
class _MutableUtterance:
    start_timestamp: datetime
    last_update_timestamp: datetime
    speaker: str
    observed_text: str
    final_text: str
    record_hashes: list[str]
    logger_truncated: bool
    observed_forms: set[str]

    @classmethod
    def from_record(cls, record: CaptionRecord) -> _MutableUtterance:
        return cls(
            start_timestamp=record.timestamp,
            last_update_timestamp=record.timestamp,
            speaker=record.speaker,
            observed_text=record.text,
            final_text=record.text,
            record_hashes=[record.record_sha256],
            logger_truncated=record.logger_truncated,
            observed_forms={record.text},
        )

    def freeze(self) -> UtteranceEvidence:
        return UtteranceEvidence(
            start_timestamp=self.start_timestamp,
            last_update_timestamp=self.last_update_timestamp,
            speaker=self.speaker,
            text=self.final_text,
            record_hashes=tuple(self.record_hashes),
            logger_truncated=self.logger_truncated,
        )


def coalesce_caption_records(
    records: Sequence[CaptionRecord],
) -> tuple[UtteranceEvidence, ...]:
    """Retain only a final proven monotonic branch for each utterance.

    Exact repeats do nothing. Prefix growth replaces the current final form.
    A prefix shrink is treated as Teams DOM recycling only when it returns to
    an exact form already observed in this utterance. It moves the branch point
    but does not erase the longer evidence. Growth from that branch may then
    replace the final form. Speaker changes and same-speaker non-prefix
    replacements are real boundaries; no unrelated text is joined.
    """

    if not records:
        _refuse("caption_evidence_absent")
    utterances: list[UtteranceEvidence] = []
    active = _MutableUtterance.from_record(records[0])
    for record in records[1:]:
        if record.speaker != active.speaker:
            utterances.append(active.freeze())
            active = _MutableUtterance.from_record(record)
            continue
        if record.text == active.observed_text:
            active.logger_truncated = active.logger_truncated or record.logger_truncated
            continue
        if record.text.startswith(active.observed_text):
            active.observed_text = record.text
            active.final_text = record.text
            active.last_update_timestamp = record.timestamp
            active.record_hashes.append(record.record_sha256)
            active.observed_forms.add(record.text)
            active.logger_truncated = active.logger_truncated or record.logger_truncated
            continue
        if active.observed_text.startswith(record.text):
            if record.text not in active.observed_forms:
                _refuse("caption_shrink_ambiguous")
            active.observed_text = record.text
            active.record_hashes.append(record.record_sha256)
            active.logger_truncated = active.logger_truncated or record.logger_truncated
            continue
        utterances.append(active.freeze())
        active = _MutableUtterance.from_record(record)
    utterances.append(active.freeze())
    return tuple(utterances)


def _relative_seconds(timestamp: datetime, session_start: datetime) -> float:
    value = (timestamp - session_start).total_seconds()
    if value < 0:
        _refuse("caption_precedes_session")
    return round(value, 6)


def build_candidates(
    meeting: ArchivedMeeting,
    session: ArchivedSession,
    utterances: Sequence[UtteranceEvidence],
) -> tuple[RecoveryCandidate, ...]:
    candidates: list[RecoveryCandidate] = []
    for index, utterance in enumerate(utterances):
        if index + 1 < len(utterances):
            end_timestamp = utterances[index + 1].start_timestamp
            end_basis = "next_utterance_boundary"
        else:
            floor = utterance.start_timestamp + timedelta(
                seconds=MIN_FINAL_DURATION_SECONDS
            )
            end_timestamp = max(utterance.last_update_timestamp, floor)
            end_basis = "final_update_or_minimum_duration"
        if end_timestamp <= utterance.start_timestamp:
            _refuse("utterance_duration_not_positive", meeting_id=meeting.meeting_id)
        start_time = _relative_seconds(
            utterance.start_timestamp, session.session_start_time
        )
        end_time = _relative_seconds(end_timestamp, session.session_start_time)
        if end_time - start_time < 0.001:
            _refuse("utterance_duration_not_persistable", meeting_id=meeting.meeting_id)

        provenance = {
            "version": "teams-caption-v1",
            "meeting_id": meeting.meeting_id,
            "session_uid": session.session_uid,
            "start_timestamp": _iso_utc(utterance.start_timestamp),
            "last_update_timestamp": _iso_utc(utterance.last_update_timestamp),
            "end_timestamp": _iso_utc(end_timestamp),
            "end_basis": end_basis,
            "speaker": utterance.speaker,
            "text": utterance.text,
            "record_hashes": utterance.record_hashes,
            "logger_truncated": utterance.logger_truncated,
        }
        provenance_sha256 = _sha256_json(provenance)
        segment_id = f"{SEGMENT_PREFIX}{meeting.meeting_id}:{provenance_sha256}"
        candidates.append(
            RecoveryCandidate(
                meeting_id=meeting.meeting_id,
                session_uid=session.session_uid,
                segment_id=segment_id,
                start_time=start_time,
                end_time=end_time,
                text=utterance.text,
                speaker=utterance.speaker,
                language=None,
                provenance_sha256=provenance_sha256,
                logger_truncated=utterance.logger_truncated,
                end_basis=end_basis,
            )
        )
    segment_ids = [candidate.segment_id for candidate in candidates]
    if len(segment_ids) != len(set(segment_ids)):
        _refuse("deterministic_id_collision", meeting_id=meeting.meeting_id)
    previous_end = -math.inf
    for candidate in candidates:
        if candidate.start_time < previous_end:
            _refuse("candidate_timeline_not_monotonic", meeting_id=meeting.meeting_id)
        if candidate.end_time <= candidate.start_time:
            _refuse("candidate_timeline_not_positive", meeting_id=meeting.meeting_id)
        previous_end = candidate.end_time
    return tuple(candidates)


def build_recovery_plan(
    archive_root: Path,
    expected_meeting_ids: Iterable[int],
) -> RecoveryPlan:
    expected = frozenset(expected_meeting_ids)
    if not expected or any(
        isinstance(value, bool) or not isinstance(value, int) or value <= 0
        for value in expected
    ):
        _refuse("expected_meeting_ids_required")
    archive = verify_archive(archive_root)
    meetings = load_archived_meetings(archive, expected)
    sessions = load_archived_sessions(archive)
    target_sessions = _sessions_by_meeting(sessions, meetings)
    validate_no_archived_recording_objects(archive, target_sessions)

    meeting_plans: list[MeetingRecoveryPlan] = []
    for meeting_id in sorted(meetings):
        meeting = meetings[meeting_id]
        session = target_sessions[meeting_id]
        records = parse_caption_records(meeting, session)
        utterances = coalesce_caption_records(records)
        candidates = build_candidates(meeting, session, utterances)
        candidate_set_sha256 = _sha256_json(
            [candidate.segment_id for candidate in candidates]
        )
        meeting_plans.append(
            MeetingRecoveryPlan(
                meeting=meeting,
                session=session,
                candidates=candidates,
                candidate_set_sha256=candidate_set_sha256,
                archive_identity_sha256=_sha256_json(
                    {
                        "meeting": meeting.identity_payload(),
                        "session": session.identity_payload(),
                    }
                ),
                caption_text_truncated=any(
                    candidate.logger_truncated for candidate in candidates
                ),
            )
        )
    all_ids = [
        candidate.segment_id
        for meeting_plan in meeting_plans
        for candidate in meeting_plan.candidates
    ]
    return RecoveryPlan(
        manifest_sha256=archive.manifest_sha256,
        meetings=tuple(meeting_plans),
        candidate_set_sha256=_sha256_json(all_ids),
    )


def safe_plan_summary(
    plan: RecoveryPlan,
    *,
    candidate_status: Mapping[str, str] | None = None,
    mode: str = "PLAN",
) -> dict[str, Any]:
    status_by_id = candidate_status or {}
    meetings: list[dict[str, Any]] = []
    for meeting_plan in plan.meetings:
        candidates = []
        for candidate in meeting_plan.candidates:
            safe = candidate.safe_dict()
            safe["status"] = status_by_id.get(
                candidate.segment_id,
                "NOT_CHECKED" if candidate_status is None else "CONFLICT",
            )
            candidates.append(safe)
        meetings.append(
            {
                "meeting_id": meeting_plan.meeting.meeting_id,
                "session_id": meeting_plan.session.row_id,
                "candidate_count": len(meeting_plan.candidates),
                "candidate_set_sha256": meeting_plan.candidate_set_sha256,
                "archive_identity_sha256": meeting_plan.archive_identity_sha256,
                "archived_recording_object": "ABSENT",
                "archive_head_truncated": _presence(
                    meeting_plan.meeting.bot_logs_truncated
                ),
                "caption_text_truncated": _presence(
                    meeting_plan.caption_text_truncated
                ),
                "transcript_completeness": "INCOMPLETE_TAIL_ONLY",
                "timing_range": {
                    "start": meeting_plan.candidates[0].start_time,
                    "end": meeting_plan.candidates[-1].end_time,
                },
                "candidates": candidates,
            }
        )
    return {
        "tool": TOOL_NAME,
        "version": TOOL_VERSION,
        "mode": mode,
        "manifest": "PRESENT",
        "manifest_sha256": plan.manifest_sha256,
        "candidate_count": len(plan.candidates),
        "candidate_set_sha256": plan.candidate_set_sha256,
        "minimum_final_duration_seconds": MIN_FINAL_DURATION_SECONDS,
        "live_state": "NOT_CHECKED" if candidate_status is None else "CHECKED",
        "meetings": meetings,
    }


def _transcript_matches_candidate(
    row: ExistingTranscript, candidate: RecoveryCandidate
) -> bool:
    return (
        row.meeting_id == candidate.meeting_id
        and math.isclose(
            row.start_time, candidate.start_time, rel_tol=0.0, abs_tol=1e-9
        )
        and math.isclose(row.end_time, candidate.end_time, rel_tol=0.0, abs_tol=1e-9)
        and row.text == candidate.text
        and row.speaker == candidate.speaker
        and row.language == candidate.language
        and row.session_uid == candidate.session_uid
        and row.segment_id == candidate.segment_id
    )


def plan_transcript_inserts(
    plan: RecoveryPlan,
    existing_rows: Sequence[ExistingTranscript],
) -> InsertPlanningResult:
    """Classify an exact rerun without permitting nearby transcript rows."""

    candidates = {candidate.segment_id: candidate for candidate in plan.candidates}
    target_meetings = {
        meeting_plan.meeting.meeting_id for meeting_plan in plan.meetings
    }
    seen: set[str] = set()
    present: list[RecoveryCandidate] = []
    for row in existing_rows:
        if row.meeting_id not in target_meetings:
            _refuse("unexpected_live_transcript_scope")
        if (
            row.segment_id is None
            or _BACKFILL_SEGMENT_RE.fullmatch(row.segment_id) is None
        ):
            _refuse("existing_non_backfill_transcript", meeting_id=row.meeting_id)
        candidate = candidates.get(row.segment_id)
        if candidate is None:
            _refuse("conflicting_backfill_row", meeting_id=row.meeting_id)
        if row.segment_id in seen:
            _refuse("duplicate_backfill_row", meeting_id=row.meeting_id)
        seen.add(row.segment_id)
        if not _transcript_matches_candidate(row, candidate):
            _refuse("conflicting_backfill_row", meeting_id=row.meeting_id)
        present.append(candidate)
    missing = [
        candidate for candidate in plan.candidates if candidate.segment_id not in seen
    ]
    return InsertPlanningResult(missing=tuple(missing), present=tuple(present))


def _mapping_rows(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    return [dict(row) for row in rows]


def validate_live_identity(
    plan: RecoveryPlan,
    meeting_rows: Sequence[Mapping[str, Any]],
    session_rows: Sequence[Mapping[str, Any]],
    recording_rows: Sequence[Mapping[str, Any]],
) -> None:
    """Require live meeting/session rows to equal their archived identities."""

    live_meetings = _mapping_rows(meeting_rows)
    live_sessions = _mapping_rows(session_rows)
    live_recordings = _mapping_rows(recording_rows)
    if live_recordings:
        meeting_id = live_recordings[0].get("meeting_id")
        _refuse(
            "live_recording_row_present",
            meeting_id=meeting_id if isinstance(meeting_id, int) else None,
        )

    for meeting_plan in plan.meetings:
        archived = meeting_plan.meeting
        matching_meetings = [
            row for row in live_meetings if row.get("meeting_id") == archived.meeting_id
        ]
        if len(matching_meetings) != 1:
            _refuse("live_meeting_identity_missing", meeting_id=archived.meeting_id)
        live = matching_meetings[0]
        data_json = live.get("data_json")
        if not isinstance(data_json, str):
            _refuse("live_meeting_identity_mismatch", meeting_id=archived.meeting_id)
        try:
            live_data = json.loads(data_json)
        except json.JSONDecodeError:
            _refuse("live_meeting_identity_mismatch", meeting_id=archived.meeting_id)
        if not isinstance(live_data, dict):
            _refuse("live_meeting_identity_mismatch", meeting_id=archived.meeting_id)
        if live_data.get("transcription_source") == DEFERRED_TRANSCRIPTION_SOURCE:
            _refuse("deferred_recording_output_present", meeting_id=archived.meeting_id)
        expected = archived.identity_payload()
        actual = {
            "meeting_id": live.get("meeting_id"),
            "user_id": live.get("user_id"),
            "platform": live.get("platform"),
            "platform_specific_id": live.get("platform_specific_id"),
            "status": live.get("status"),
            "start_time": _iso_utc(
                _coerce_db_timestamp(
                    live.get("start_time"), code="live_meeting_identity_mismatch"
                )
            ),
            "end_time": _iso_utc(
                _coerce_db_timestamp(
                    live.get("end_time"), code="live_meeting_identity_mismatch"
                )
            ),
            "created_at": _iso_utc(
                _coerce_db_timestamp(
                    live.get("created_at"), code="live_meeting_identity_mismatch"
                )
            ),
            "updated_at": _iso_utc(
                _coerce_db_timestamp(
                    live.get("updated_at"), code="live_meeting_identity_mismatch"
                )
            ),
            "data": live_data,
        }
        if actual != expected:
            _refuse("live_meeting_identity_mismatch", meeting_id=archived.meeting_id)

        archived_session = meeting_plan.session
        matching_sessions = [
            row for row in live_sessions if row.get("meeting_id") == archived.meeting_id
        ]
        if len(matching_sessions) != 1:
            _refuse("live_session_identity_missing", meeting_id=archived.meeting_id)
        live_session = matching_sessions[0]
        actual_session = {
            "id": live_session.get("id"),
            "meeting_id": live_session.get("meeting_id"),
            "session_uid": live_session.get("session_uid"),
            "session_start_time": _iso_utc(
                _coerce_db_timestamp(
                    live_session.get("session_start_time"),
                    code="live_session_identity_mismatch",
                )
            ),
        }
        if actual_session != archived_session.identity_payload():
            _refuse("live_session_identity_mismatch", meeting_id=archived.meeting_id)


_MEETING_SELECT = """
SELECT
    id AS meeting_id,
    user_id,
    platform,
    platform_specific_id,
    status,
    start_time,
    end_time,
    created_at,
    updated_at,
    data::text AS data_json
FROM meetings
WHERE id = ANY($1::int[])
ORDER BY id
"""

_SESSION_SELECT = """
SELECT id, meeting_id, session_uid, session_start_time
FROM meeting_sessions
WHERE meeting_id = ANY($1::int[])
ORDER BY meeting_id, id
"""

_RECORDING_SELECT = """
SELECT id, meeting_id, session_uid, status
FROM recordings
WHERE meeting_id = ANY($1::int[])
ORDER BY meeting_id, id
"""

_TRANSCRIPT_SELECT = """
SELECT
    meeting_id,
    start_time,
    end_time,
    text,
    speaker,
    language,
    session_uid,
    segment_id
FROM transcriptions
WHERE meeting_id = ANY($1::int[])
ORDER BY meeting_id, id
"""

_TRANSCRIPT_INSERT = """
INSERT INTO transcriptions (
    meeting_id,
    start_time,
    end_time,
    text,
    speaker,
    language,
    session_uid,
    segment_id,
    created_at
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, CURRENT_TIMESTAMP)
ON CONFLICT (meeting_id, segment_id) WHERE segment_id IS NOT NULL
DO NOTHING
RETURNING meeting_id, segment_id
"""


def _existing_transcript_from_row(
    row: Mapping[str, Any],
) -> ExistingTranscript:
    try:
        return ExistingTranscript(
            meeting_id=int(row["meeting_id"]),
            start_time=float(row["start_time"]),
            end_time=float(row["end_time"]),
            text=row["text"],
            speaker=row.get("speaker"),
            language=row.get("language"),
            session_uid=row.get("session_uid"),
            segment_id=row.get("segment_id"),
        )
    except (KeyError, TypeError, ValueError, OverflowError):
        _refuse("live_transcript_shape_invalid")


async def inspect_live_state_with_connection(
    connection: Any,
    plan: RecoveryPlan,
    *,
    lock: bool,
) -> InsertPlanningResult:
    meeting_ids = [meeting_plan.meeting.meeting_id for meeting_plan in plan.meetings]
    lock_suffix = " FOR UPDATE" if lock else ""
    meeting_rows = await connection.fetch(_MEETING_SELECT + lock_suffix, meeting_ids)
    session_rows = await connection.fetch(_SESSION_SELECT + lock_suffix, meeting_ids)
    recording_rows = await connection.fetch(
        _RECORDING_SELECT + lock_suffix, meeting_ids
    )
    transcript_rows = await connection.fetch(
        _TRANSCRIPT_SELECT + lock_suffix, meeting_ids
    )
    validate_live_identity(plan, meeting_rows, session_rows, recording_rows)
    existing = [_existing_transcript_from_row(dict(row)) for row in transcript_rows]
    return plan_transcript_inserts(plan, existing)


async def inspect_live_plan(plan: RecoveryPlan, dsn: str) -> InsertPlanningResult:
    try:
        import asyncpg

        connection = await asyncpg.connect(dsn)
        try:
            async with connection.transaction(
                isolation="repeatable_read", readonly=True
            ):
                return await inspect_live_state_with_connection(
                    connection, plan, lock=False
                )
        finally:
            await connection.close()
    except RecoveryRefusal:
        raise
    except Exception:
        _refuse("database_read_failed")


async def apply_with_connection(connection: Any, plan: RecoveryPlan) -> tuple[int, int]:
    """Apply all inserts in one serializable transaction."""

    inserted_count = 0
    async with connection.transaction(isolation="serializable"):
        insertion_plan = await inspect_live_state_with_connection(
            connection, plan, lock=True
        )
        for candidate in insertion_plan.missing:
            inserted = await connection.fetchrow(
                _TRANSCRIPT_INSERT,
                candidate.meeting_id,
                candidate.start_time,
                candidate.end_time,
                candidate.text,
                candidate.speaker,
                candidate.language,
                candidate.session_uid,
                candidate.segment_id,
            )
            if inserted is not None:
                inserted_count += 1

        final_rows = await connection.fetch(
            _TRANSCRIPT_SELECT + " FOR UPDATE",
            [meeting_plan.meeting.meeting_id for meeting_plan in plan.meetings],
        )
        final_plan = plan_transcript_inserts(
            plan,
            [_existing_transcript_from_row(dict(row)) for row in final_rows],
        )
        if final_plan.missing:
            _refuse("post_insert_verification_failed")
    return inserted_count, len(plan.candidates) - inserted_count


async def apply_recovery(plan: RecoveryPlan, dsn: str) -> tuple[int, int]:
    try:
        import asyncpg

        connection = await asyncpg.connect(dsn)
        try:
            return await apply_with_connection(connection, plan)
        finally:
            await connection.close()
    except RecoveryRefusal:
        raise
    except Exception:
        _refuse("database_apply_failed")


def validate_apply_confirmation(
    plan: RecoveryPlan,
    confirmation: str | None,
    result_path: Path | None,
) -> Path:
    if confirmation is None:
        _refuse("apply_confirmation_required")
    if not hmac.compare_digest(confirmation, plan.manifest_sha256):
        _refuse("apply_confirmation_mismatch")
    if result_path is None:
        _refuse("apply_result_path_required")
    return result_path


def validate_pel_apply_confirmation(
    archive: VerifiedArchive,
    confirmation: str | None,
    result_path: Path | None,
) -> Path:
    if not confirmation:
        _refuse("pel_apply_confirmation_required")
    if not hmac.compare_digest(confirmation, archive.manifest_sha256):
        _refuse("pel_apply_confirmation_mismatch")
    if result_path is None:
        _refuse("pel_apply_result_path_required")
    return result_path


def validate_private_result_path(result_path: Path, *, archive_root: Path) -> Path:
    destination = result_path.expanduser()
    parent = destination.parent.resolve()
    if not parent.is_dir():
        _refuse("result_parent_unavailable")
    resolved_destination = parent / destination.name
    archive_resolved = archive_root.resolve()
    if resolved_destination == archive_resolved or archive_resolved in (
        resolved_destination.parents
    ):
        _refuse("result_path_inside_source_archive")
    if destination.exists() or destination.is_symlink():
        try:
            destination_lstat = destination.lstat()
        except OSError:
            _refuse("result_path_invalid")
        if stat.S_ISLNK(destination_lstat.st_mode) or not stat.S_ISREG(
            destination_lstat.st_mode
        ):
            _refuse("result_path_invalid")
    return resolved_destination


def preflight_private_result_path(result_path: Path, *, archive_root: Path) -> None:
    """Prove a private atomic temp file is writable before DB mutation."""

    destination = validate_private_result_path(result_path, archive_root=archive_root)
    descriptor = -1
    temporary_name = ""
    try:
        descriptor, temporary_name = tempfile.mkstemp(
            prefix=f".{destination.name}.preflight.", dir=destination.parent
        )
        os.fchmod(descriptor, 0o600)
        os.fsync(descriptor)
    except OSError:
        _refuse("result_write_preflight_failed")
    finally:
        if descriptor >= 0:
            os.close(descriptor)
        if temporary_name:
            try:
                os.unlink(temporary_name)
            except OSError:
                pass


def write_private_result_atomic(
    result_path: Path,
    payload: Mapping[str, Any],
    *,
    archive_root: Path,
) -> None:
    resolved_destination = validate_private_result_path(
        result_path, archive_root=archive_root
    )
    parent = resolved_destination.parent

    encoded = (
        json.dumps(
            payload,
            sort_keys=True,
            indent=2,
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
        + b"\n"
    )
    descriptor = -1
    temporary_name = ""
    try:
        descriptor, temporary_name = tempfile.mkstemp(
            prefix=f".{resolved_destination.name}.", dir=parent
        )
        os.fchmod(descriptor, 0o600)
        with os.fdopen(descriptor, "wb", closefd=True) as output:
            descriptor = -1
            output.write(encoded)
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary_name, resolved_destination)
        temporary_name = ""
        os.chmod(resolved_destination, 0o600)
        directory_descriptor = os.open(parent, os.O_RDONLY)
        try:
            os.fsync(directory_descriptor)
        finally:
            os.close(directory_descriptor)
    except RecoveryRefusal:
        raise
    except OSError:
        _refuse("result_write_failed")
    finally:
        if descriptor >= 0:
            os.close(descriptor)
        if temporary_name:
            try:
                os.unlink(temporary_name)
            except OSError:
                pass


def _positive_int_value(value: Any, *, code: str) -> int:
    if isinstance(value, bool):
        _refuse(code)
    try:
        result = int(value)
    except (TypeError, ValueError, OverflowError):
        _refuse(code)
    if result <= 0 or str(result) != str(value):
        _refuse(code)
    return result


def _finite_float(value: Any, *, code: str) -> float:
    if isinstance(value, bool):
        _refuse(code)
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError):
        _refuse(code)
    if not math.isfinite(result):
        _refuse(code)
    return result


def _transcript_fingerprint(values: Mapping[str, Any]) -> str:
    canonical = {
        "meeting_id": int(values["meeting_id"]),
        "start_time": float(values["start_time"]),
        "end_time": float(values["end_time"]),
        "text": values["text"],
        "speaker": values.get("speaker"),
        "language": values.get("language"),
        "session_uid": values.get("session_uid"),
        "segment_id": values.get("segment_id"),
    }
    return _sha256_json(canonical)


def load_pel_evidence(
    archive: VerifiedArchive,
) -> tuple[str, str, tuple[PelEvidence, ...]]:
    value = _load_json(
        archive.entries["redis-collector-pel.json"],
        code="pel_archive_invalid",
    )
    if not isinstance(value, dict):
        _refuse("pel_archive_invalid")
    stream = value.get("stream")
    group = value.get("group")
    entries = value.get("entries")
    pending_count = value.get("pending_count")
    if (
        not isinstance(stream, str)
        or not stream
        or not isinstance(group, str)
        or not group
        or not isinstance(entries, list)
        or isinstance(pending_count, bool)
        or not isinstance(pending_count, int)
        or pending_count != len(entries)
    ):
        _refuse("pel_archive_invalid")

    sessions = load_archived_sessions(archive)
    session_by_meeting = {session.meeting_id: session for session in sessions}
    evidence: list[PelEvidence] = []
    seen_message_ids: set[str] = set()
    seen_segments: set[tuple[int, str]] = set()
    for entry in entries:
        if not isinstance(entry, dict):
            _refuse("pel_archive_invalid")
        pending = entry.get("pending")
        stream_entries = entry.get("stream_entries")
        if not isinstance(pending, dict) or not isinstance(stream_entries, list):
            _refuse("pel_archive_invalid")
        message_id = pending.get("message_id")
        if (
            not isinstance(message_id, str)
            or _MESSAGE_ID_RE.fullmatch(message_id) is None
            or message_id in seen_message_ids
            or len(stream_entries) != 1
        ):
            _refuse("pel_archive_invalid")
        stream_row = stream_entries[0]
        if (
            not isinstance(stream_row, list)
            or len(stream_row) != 2
            or stream_row[0] != message_id
            or not isinstance(stream_row[1], dict)
            or set(stream_row[1]) != {"payload"}
            or not isinstance(stream_row[1]["payload"], str)
        ):
            _refuse("pel_stream_shape_unproven")
        fields = {"payload": stream_row[1]["payload"]}
        try:
            payload = json.loads(fields["payload"])
        except json.JSONDecodeError:
            _refuse("pel_payload_invalid")
        if not isinstance(payload, dict):
            _refuse("pel_payload_invalid")
        required_payload = {
            "meeting_id",
            "platform",
            "segments",
            "token",
            "type",
            "uid",
        }
        if (
            not required_payload.issubset(payload)
            or payload.get("type") != "transcription"
        ):
            _refuse("pel_payload_shape_unproven")
        meeting_id = _positive_int_value(
            payload.get("meeting_id"), code="pel_meeting_identity_invalid"
        )
        session_uid = payload.get("uid")
        if (
            not isinstance(session_uid, str)
            or not _SESSION_UID_RE.fullmatch(session_uid)
            or meeting_id not in session_by_meeting
            or session_by_meeting[meeting_id].session_uid != session_uid
        ):
            _refuse("pel_session_identity_mismatch", meeting_id=meeting_id)
        if not isinstance(payload.get("token"), str) or not payload["token"]:
            _refuse("pel_payload_shape_unproven", meeting_id=meeting_id)
        if not isinstance(payload.get("platform"), str) or not payload["platform"]:
            _refuse("pel_payload_shape_unproven", meeting_id=meeting_id)
        segments = payload.get("segments")
        if not isinstance(segments, list) or len(segments) != 1:
            _refuse("pel_segment_shape_unproven", meeting_id=meeting_id)
        segment = segments[0]
        required_segment = {
            "start",
            "end",
            "text",
            "speaker",
            "language",
            "completed",
            "segment_id",
        }
        if not isinstance(segment, dict) or not required_segment.issubset(segment):
            _refuse("pel_segment_shape_unproven", meeting_id=meeting_id)
        start_time = _finite_float(
            segment.get("start"), code="pel_segment_shape_unproven"
        )
        end_time = _finite_float(segment.get("end"), code="pel_segment_shape_unproven")
        text_value = segment.get("text")
        speaker_value = segment.get("speaker")
        language_value = segment.get("language")
        segment_id = segment.get("segment_id")
        if (
            end_time - start_time < 0.001
            or segment.get("completed") is not True
            or not isinstance(text_value, str)
            or not text_value.strip()
            or not isinstance(speaker_value, str)
            or not speaker_value.strip()
            or language_value is not None
            and not isinstance(language_value, str)
            or not isinstance(segment_id, str)
            or not segment_id
            or (meeting_id, segment_id) in seen_segments
        ):
            _refuse("pel_segment_shape_unproven", meeting_id=meeting_id)
        transcript_values = {
            "meeting_id": meeting_id,
            "start_time": start_time,
            "end_time": end_time,
            "text": text_value,
            "speaker": speaker_value,
            "language": language_value,
            "session_uid": session_uid,
            "segment_id": segment_id,
        }
        evidence.append(
            PelEvidence(
                message_id=message_id,
                meeting_id=meeting_id,
                session_uid=session_uid,
                segment_id=segment_id,
                stream_fingerprint=_sha256_json(
                    {"message_id": message_id, "fields": fields}
                ),
                transcript_fingerprint=_transcript_fingerprint(transcript_values),
                stream_fields=fields,
                transcript_values=transcript_values,
            )
        )
        seen_message_ids.add(message_id)
        seen_segments.add((meeting_id, segment_id))
    return stream, group, tuple(evidence)


def build_pel_recovery_plan(
    archive: VerifiedArchive,
    *,
    admin_secret: str,
    expected_meeting_ids: Sequence[int] = (),
    now: datetime | None = None,
) -> PelRecoveryPlan:
    """Parse manifest-verified PEL evidence and authenticate every token."""

    stream, group, evidence = load_pel_evidence(archive)
    if not evidence:
        _refuse("pel_archive_empty")
    actual_meeting_ids = sorted({item.meeting_id for item in evidence})
    if expected_meeting_ids:
        expected = list(expected_meeting_ids)
        if (
            any(isinstance(value, bool) or value <= 0 for value in expected)
            or len(set(expected)) != len(expected)
            or sorted(expected) != actual_meeting_ids
        ):
            _refuse("pel_expected_meetings_mismatch")

    archived_sessions = load_archived_sessions(archive)
    session_by_identity: dict[tuple[int, str], ArchivedSession] = {}
    for item in evidence:
        identity = (item.meeting_id, item.session_uid)
        matches = [
            session
            for session in archived_sessions
            if (session.meeting_id, session.session_uid) == identity
        ]
        if len(matches) != 1:
            _refuse("pel_session_identity_mismatch", meeting_id=item.meeting_id)
        session_by_identity[identity] = matches[0]

    checked_at = now or datetime.now(timezone.utc)
    if checked_at.tzinfo is None:
        _refuse("pel_verification_time_invalid")
    expiration_by_message: dict[str, str] = {}
    for item in evidence:
        try:
            payload = json.loads(item.stream_fields["payload"])
            token = payload["token"]
        except (KeyError, TypeError, json.JSONDecodeError):
            _refuse("pel_payload_invalid", meeting_id=item.meeting_id)
        expiration_by_message[item.message_id] = _verify_pel_meeting_token(
            token,
            admin_secret=admin_secret,
            expected_meeting_id=item.meeting_id,
            now=checked_at,
        )

    return PelRecoveryPlan(
        manifest_sha256=archive.manifest_sha256,
        stream=stream,
        group=group,
        evidence=evidence,
        sessions=tuple(session_by_identity[key] for key in sorted(session_by_identity)),
        expiration_by_message=expiration_by_message,
    )


def _pel_expiration_counts(plan: PelRecoveryPlan) -> dict[str, int]:
    return {
        "EXPIRED": sum(
            value == "EXPIRED" for value in plan.expiration_by_message.values()
        ),
        "FRESH": sum(value == "FRESH" for value in plan.expiration_by_message.values()),
    }


def safe_pel_summary(
    plan: PelRecoveryPlan,
    *,
    mode: str = "PEL_PLAN_READ_ONLY",
    segment_status: str = "NOT_CHECKED",
) -> dict[str, Any]:
    meetings = []
    for meeting_id in sorted({item.meeting_id for item in plan.evidence}):
        scoped = [item for item in plan.evidence if item.meeting_id == meeting_id]
        meetings.append(
            {
                "meeting_id": meeting_id,
                "archive_count": len(scoped),
                "archive_fingerprint_sha256": _sha256_json(
                    sorted(item.stream_fingerprint for item in scoped)
                ),
                "transcript_fingerprint_sha256": _sha256_json(
                    sorted(item.transcript_fingerprint for item in scoped)
                ),
                "segment_status": segment_status,
            }
        )
    return {
        "tool": TOOL_NAME,
        "version": TOOL_VERSION,
        "mode": mode,
        "manifest": "PRESENT",
        "manifest_sha256": plan.manifest_sha256,
        "archive_count": len(plan.evidence),
        "archive_fingerprint_sha256": plan.archive_fingerprint_sha256,
        "transcript_set_sha256": plan.transcript_set_sha256,
        "token_verification": {
            "hmac_signature": "VALID",
            "immutable_claims": "VALID",
            "meeting_claim_matches_payload": "VALID",
            "expiration": _pel_expiration_counts(plan),
        },
        "segments": {
            "count": len(plan.evidence),
            "status": segment_status,
        },
        "meetings": meetings,
    }


def _redis_text(value: Any) -> str | None:
    if isinstance(value, str):
        return value
    if isinstance(value, (bytes, bytearray)):
        try:
            return bytes(value).decode("utf-8")
        except UnicodeDecodeError:
            return None
    return None


def _normalize_stream_fields(value: Any) -> dict[str, str] | None:
    if not isinstance(value, Mapping):
        return None
    result: dict[str, str] = {}
    for raw_key, raw_value in value.items():
        key = _redis_text(raw_key)
        item = _redis_text(raw_value)
        if key is None or item is None or key in result:
            return None
        result[key] = item
    return result


def _pending_message_id(value: Any) -> str | None:
    if not isinstance(value, Mapping):
        return None
    return _redis_text(value.get("message_id"))


async def inspect_exact_redis_stream(
    *,
    stream: str,
    evidence: Sequence[PelEvidence],
    redis_client: Any,
) -> dict[str, str]:
    """Read exact stream IDs and classify them without invoking write methods."""

    statuses: dict[str, str] = {}
    for item in evidence:
        rows = await redis_client.xrange(
            name=stream, min=item.message_id, max=item.message_id, count=2
        )
        if not rows:
            statuses[item.message_id] = "ABSENT"
            continue
        if len(rows) != 1:
            statuses[item.message_id] = "CONFLICT"
            continue
        raw_id, raw_fields = rows[0]
        live_id = _redis_text(raw_id)
        live_fields = _normalize_stream_fields(raw_fields)
        if live_id is None or live_fields is None:
            statuses[item.message_id] = "CONFLICT"
            continue
        fingerprint = _sha256_json({"message_id": live_id, "fields": live_fields})
        statuses[item.message_id] = (
            "PRESENT"
            if live_id == item.message_id
            and hmac.compare_digest(fingerprint, item.stream_fingerprint)
            else "CONFLICT"
        )
    return statuses


async def require_exact_redis_stream(
    plan: PelRecoveryPlan,
    redis_client: Any,
) -> None:
    statuses = await inspect_exact_redis_stream(
        stream=plan.stream,
        evidence=plan.evidence,
        redis_client=redis_client,
    )
    for item in plan.evidence:
        status = statuses.get(item.message_id)
        if status == "ABSENT":
            _refuse("pel_redis_stream_entry_absent", meeting_id=item.meeting_id)
        if status != "PRESENT":
            _refuse("pel_redis_stream_entry_conflict", meeting_id=item.meeting_id)


_PEL_MEETING_LOCK = """
SELECT id AS meeting_id
FROM meetings
WHERE id = ANY($1::int[])
ORDER BY id
FOR UPDATE
"""

_PEL_SESSION_LOCK = """
SELECT meeting_session.id, meeting_session.meeting_id,
       meeting_session.session_uid, meeting_session.session_start_time
FROM meeting_sessions AS meeting_session
JOIN UNNEST($1::int[], $2::text[])
    AS target(meeting_id, session_uid)
  ON target.meeting_id = meeting_session.meeting_id
 AND target.session_uid = meeting_session.session_uid
ORDER BY meeting_session.meeting_id, meeting_session.id
FOR UPDATE OF meeting_session
"""

_PEL_TRANSCRIPT_LOCK = """
SELECT transcript.meeting_id,
       transcript.start_time,
       transcript.end_time,
       transcript.text,
       transcript.speaker,
       transcript.language,
       transcript.session_uid,
       transcript.segment_id
FROM transcriptions AS transcript
JOIN UNNEST($1::int[], $2::text[])
    AS target(meeting_id, segment_id)
  ON target.meeting_id = transcript.meeting_id
 AND target.segment_id = transcript.segment_id
ORDER BY transcript.meeting_id, transcript.id
FOR UPDATE OF transcript
"""


def _pel_target_arrays(
    evidence: Sequence[PelEvidence],
) -> tuple[list[int], list[str]]:
    return (
        [item.meeting_id for item in evidence],
        [item.segment_id for item in evidence],
    )


def validate_pel_locked_identities(
    plan: PelRecoveryPlan,
    meeting_rows: Sequence[Mapping[str, Any]],
    session_rows: Sequence[Mapping[str, Any]],
) -> None:
    expected_meetings = {item.meeting_id for item in plan.evidence}
    try:
        actual_meetings = {int(dict(row)["meeting_id"]) for row in meeting_rows}
    except (KeyError, TypeError, ValueError, OverflowError):
        _refuse("pel_live_meeting_identity_invalid")
    if actual_meetings != expected_meetings or len(meeting_rows) != len(
        expected_meetings
    ):
        _refuse("pel_live_meeting_identity_mismatch")

    archived_sessions = {
        (session.meeting_id, session.session_uid): session for session in plan.sessions
    }
    seen: set[tuple[int, str]] = set()
    for raw_row in session_rows:
        row = dict(raw_row)
        try:
            identity = (int(row["meeting_id"]), row["session_uid"])
        except (KeyError, TypeError, ValueError, OverflowError):
            _refuse("pel_live_session_identity_invalid")
        archived = archived_sessions.get(identity)
        if archived is None or identity in seen:
            _refuse("pel_live_session_identity_mismatch", meeting_id=identity[0])
        actual = {
            "id": row.get("id"),
            "meeting_id": identity[0],
            "session_uid": identity[1],
            "session_start_time": _iso_utc(
                _coerce_db_timestamp(
                    row.get("session_start_time"),
                    code="pel_live_session_identity_invalid",
                )
            ),
        }
        if actual != archived.identity_payload():
            _refuse("pel_live_session_identity_mismatch", meeting_id=identity[0])
        seen.add(identity)
    if seen != set(archived_sessions):
        _refuse("pel_live_session_identity_mismatch")


def plan_pel_transcript_inserts(
    plan: PelRecoveryPlan,
    rows: Sequence[Mapping[str, Any]],
) -> PelInsertPlanningResult:
    targets = {(item.meeting_id, item.segment_id): item for item in plan.evidence}
    seen: set[tuple[int, str]] = set()
    present: list[PelEvidence] = []
    for raw_row in rows:
        row = dict(raw_row)
        try:
            identity = (int(row["meeting_id"]), row["segment_id"])
            fingerprint = _transcript_fingerprint(row)
        except (KeyError, TypeError, ValueError, OverflowError):
            _refuse("pel_live_transcript_shape_invalid")
        target = targets.get(identity)
        if target is None or identity in seen:
            _refuse("pel_exact_segment_conflict", meeting_id=identity[0])
        if not hmac.compare_digest(fingerprint, target.transcript_fingerprint):
            _refuse("pel_exact_segment_conflict", meeting_id=identity[0])
        seen.add(identity)
        present.append(target)
    missing = [
        item for item in plan.evidence if (item.meeting_id, item.segment_id) not in seen
    ]
    return PelInsertPlanningResult(missing=tuple(missing), present=tuple(present))


async def inspect_pel_apply_state(
    connection: Any,
    plan: PelRecoveryPlan,
) -> PelInsertPlanningResult:
    meeting_ids = sorted({item.meeting_id for item in plan.evidence})
    session_meeting_ids = [session.meeting_id for session in plan.sessions]
    session_uids = [session.session_uid for session in plan.sessions]
    transcript_meeting_ids, segment_ids = _pel_target_arrays(plan.evidence)
    meeting_rows = await connection.fetch(_PEL_MEETING_LOCK, meeting_ids)
    session_rows = await connection.fetch(
        _PEL_SESSION_LOCK, session_meeting_ids, session_uids
    )
    transcript_rows = await connection.fetch(
        _PEL_TRANSCRIPT_LOCK, transcript_meeting_ids, segment_ids
    )
    validate_pel_locked_identities(plan, meeting_rows, session_rows)
    return plan_pel_transcript_inserts(plan, transcript_rows)


async def apply_pel_with_clients(
    plan: PelRecoveryPlan,
    *,
    redis_client: Any,
    postgres_connection: Any,
) -> tuple[int, int]:
    """Insert exact archived PEL segments; Redis remains read-only."""

    await require_exact_redis_stream(plan, redis_client)
    inserted_count = 0
    async with postgres_connection.transaction(isolation="serializable"):
        insertion_plan = await inspect_pel_apply_state(postgres_connection, plan)
        for item in insertion_plan.missing:
            values = item.transcript_values
            inserted = await postgres_connection.fetchrow(
                _TRANSCRIPT_INSERT,
                values["meeting_id"],
                values["start_time"],
                values["end_time"],
                values["text"],
                values.get("speaker"),
                values.get("language"),
                values.get("session_uid"),
                values.get("segment_id"),
            )
            if inserted is not None:
                inserted_count += 1

        final_plan = await inspect_pel_apply_state(postgres_connection, plan)
        if final_plan.missing or len(final_plan.present) != len(plan.evidence):
            _refuse("pel_post_insert_verification_failed")
        await require_exact_redis_stream(plan, redis_client)
    return inserted_count, len(plan.evidence) - inserted_count


async def audit_pel_with_clients(
    *,
    stream: str,
    group: str,
    evidence: Sequence[PelEvidence],
    redis_client: Any,
    postgres_connection: Any,
) -> dict[str, Any]:
    redis_exact: set[str] = set()
    redis_absent: set[str] = set()
    redis_conflict: set[str] = set()
    pel_present: set[str] = set()
    postgres_exact: set[str] = set()
    postgres_absent: set[str] = set()
    postgres_conflict: set[str] = set()

    for item in evidence:
        rows = await redis_client.xrange(
            name=stream, min=item.message_id, max=item.message_id, count=2
        )
        if not rows:
            redis_absent.add(item.message_id)
        elif len(rows) != 1:
            redis_conflict.add(item.message_id)
        else:
            raw_id, raw_fields = rows[0]
            live_id = _redis_text(raw_id)
            live_fields = _normalize_stream_fields(raw_fields)
            if live_id is None or live_fields is None:
                redis_conflict.add(item.message_id)
            else:
                fingerprint = _sha256_json(
                    {"message_id": live_id, "fields": live_fields}
                )
                if live_id == item.message_id and hmac.compare_digest(
                    fingerprint, item.stream_fingerprint
                ):
                    redis_exact.add(item.message_id)
                else:
                    redis_conflict.add(item.message_id)

        pending = await redis_client.xpending_range(
            name=stream,
            groupname=group,
            min=item.message_id,
            max=item.message_id,
            count=2,
        )
        if any(_pending_message_id(row) == item.message_id for row in pending):
            pel_present.add(item.message_id)

        rows = await postgres_connection.fetch(
            """
            SELECT
                meeting_id,
                start_time,
                end_time,
                text,
                speaker,
                language,
                session_uid,
                segment_id
            FROM transcriptions
            WHERE meeting_id = $1 AND segment_id = $2
            ORDER BY id
            """,
            item.meeting_id,
            item.segment_id,
        )
        if not rows:
            postgres_absent.add(item.message_id)
        elif len(rows) != 1:
            postgres_conflict.add(item.message_id)
        else:
            try:
                fingerprint = _transcript_fingerprint(dict(rows[0]))
            except (KeyError, TypeError, ValueError, OverflowError):
                postgres_conflict.add(item.message_id)
            else:
                if hmac.compare_digest(fingerprint, item.transcript_fingerprint):
                    postgres_exact.add(item.message_id)
                else:
                    postgres_conflict.add(item.message_id)

    by_meeting: list[dict[str, Any]] = []
    for meeting_id in sorted({item.meeting_id for item in evidence}):
        scoped = [item for item in evidence if item.meeting_id == meeting_id]
        scoped_ids = {item.message_id for item in scoped}
        by_meeting.append(
            {
                "meeting_id": meeting_id,
                "archive_count": len(scoped),
                "archive_fingerprint_sha256": _sha256_json(
                    sorted(item.stream_fingerprint for item in scoped)
                ),
                "redis_exact": len(scoped_ids & redis_exact),
                "redis_absent": len(scoped_ids & redis_absent),
                "redis_conflict": len(scoped_ids & redis_conflict),
                "pel_present": len(scoped_ids & pel_present),
                "postgres_exact": len(scoped_ids & postgres_exact),
                "postgres_absent": len(scoped_ids & postgres_absent),
                "postgres_conflict": len(scoped_ids & postgres_conflict),
            }
        )
    return {
        "tool": TOOL_NAME,
        "version": TOOL_VERSION,
        "mode": "PEL_AUDIT_READ_ONLY",
        "archive_count": len(evidence),
        "archive_fingerprint_sha256": _sha256_json(
            sorted(item.stream_fingerprint for item in evidence)
        ),
        "redis_stream": {
            "exact": len(redis_exact),
            "absent": len(redis_absent),
            "conflict": len(redis_conflict),
        },
        "redis_pel": {
            "present": len(pel_present),
            "absent": len(evidence) - len(pel_present),
        },
        "postgres": {
            "exact": len(postgres_exact),
            "absent": len(postgres_absent),
            "conflict": len(postgres_conflict),
        },
        "meetings": by_meeting,
    }


async def run_pel_audit(
    plan: PelRecoveryPlan,
    *,
    redis_url: str,
    postgres_dsn: str,
) -> dict[str, Any]:
    try:
        import asyncpg
        import redis.asyncio as redis_async

        redis_client = redis_async.Redis.from_url(redis_url, decode_responses=False)
        postgres_connection = await asyncpg.connect(postgres_dsn)
        try:
            async with postgres_connection.transaction(
                isolation="repeatable_read", readonly=True
            ):
                return await audit_pel_with_clients(
                    stream=plan.stream,
                    group=plan.group,
                    evidence=plan.evidence,
                    redis_client=redis_client,
                    postgres_connection=postgres_connection,
                )
        finally:
            await postgres_connection.close()
            await redis_client.aclose()
    except RecoveryRefusal:
        raise
    except Exception:
        _refuse("pel_audit_failed")


async def run_pel_apply(
    plan: PelRecoveryPlan,
    *,
    redis_url: str,
    postgres_dsn: str,
) -> tuple[int, int]:
    redis_client: Any = None
    postgres_connection: Any = None
    try:
        import asyncpg
        import redis.asyncio as redis_async

        redis_client = redis_async.Redis.from_url(redis_url, decode_responses=False)
        postgres_connection = await asyncpg.connect(postgres_dsn)
        return await apply_pel_with_clients(
            plan,
            redis_client=redis_client,
            postgres_connection=postgres_connection,
        )
    except RecoveryRefusal:
        raise
    except Exception:
        _refuse("pel_apply_failed")
    finally:
        if postgres_connection is not None:
            await postgres_connection.close()
        if redis_client is not None:
            await redis_client.aclose()


def _required_secret_from_environment(name: str, *, code: str) -> str:
    if not name or not re.fullmatch(r"[A-Z][A-Z0-9_]{0,127}", name):
        _refuse("credential_environment_name_invalid")
    value = os.environ.get(name)
    if not value:
        _refuse(code)
    return value


def _candidate_statuses(result: InsertPlanningResult) -> dict[str, str]:
    statuses = {candidate.segment_id: "ABSENT" for candidate in result.missing}
    statuses.update({candidate.segment_id: "PRESENT" for candidate in result.present})
    return statuses


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Plan or explicitly apply manifest-bound Teams caption/PEL recovery."
        )
    )
    parser.add_argument("--archive", required=True, type=Path)
    parser.add_argument(
        "--expected-meeting-id",
        action="append",
        type=int,
        default=[],
        help="Expected archived recovery meeting ID; repeat for each ID.",
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--apply", action="store_true")
    mode.add_argument(
        "--pel-plan",
        action="store_true",
        help="Authenticate archived PEL evidence without live connections.",
    )
    mode.add_argument(
        "--pel-audit",
        action="store_true",
        help="Read-only Redis/PostgreSQL audit of archived PEL evidence.",
    )
    mode.add_argument(
        "--pel-apply",
        action="store_true",
        help="Manifest-confirmed PostgreSQL-only PEL recovery.",
    )
    parser.add_argument(
        "--live-check",
        action="store_true",
        help="Run a read-only PostgreSQL identity/transcript preflight.",
    )
    parser.add_argument("--confirm-manifest-sha256")
    parser.add_argument("--result-path", type=Path)
    parser.add_argument("--admin-secret-env", default="BLACKBIRD_ADMIN_SECRET")
    parser.add_argument("--postgres-dsn-env", default="BLACKBIRD_POSTGRES_DSN")
    parser.add_argument("--redis-url-env", default="BLACKBIRD_REDIS_URL")
    return parser


def _emit(payload: Mapping[str, Any], *, stream: Any = None) -> None:
    destination = sys.stdout if stream is None else stream
    print(
        json.dumps(
            payload,
            sort_keys=True,
            indent=2,
            ensure_ascii=False,
            allow_nan=False,
        ),
        file=destination,
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        pel_mode = args.pel_plan or args.pel_audit or args.pel_apply
        if pel_mode:
            if args.live_check:
                _refuse("pel_mode_arguments_invalid")
            if not args.pel_apply and (
                args.confirm_manifest_sha256 is not None or args.result_path is not None
            ):
                _refuse("pel_read_only_arguments_invalid")

            # The manifest is verified before any archived PEL payload is parsed.
            archive = verify_archive(args.archive)
            result_path: Path | None = None
            if args.pel_apply:
                result_path = validate_pel_apply_confirmation(
                    archive,
                    args.confirm_manifest_sha256,
                    args.result_path,
                )
                preflight_private_result_path(result_path, archive_root=args.archive)

            admin_secret = _required_secret_from_environment(
                args.admin_secret_env, code="admin_secret_required"
            )
            pel_plan = build_pel_recovery_plan(
                archive,
                admin_secret=admin_secret,
                expected_meeting_ids=args.expected_meeting_id,
            )
            if args.pel_plan:
                _emit(safe_pel_summary(pel_plan))
                return 0

            postgres_dsn = _required_secret_from_environment(
                args.postgres_dsn_env, code="postgres_dsn_required"
            )
            redis_url = _required_secret_from_environment(
                args.redis_url_env, code="redis_url_required"
            )
            if args.pel_audit:
                audit = asyncio.run(
                    run_pel_audit(
                        pel_plan,
                        redis_url=redis_url,
                        postgres_dsn=postgres_dsn,
                    )
                )
                if audit["postgres"]["conflict"]:
                    segment_status = "CONFLICT"
                elif audit["postgres"]["exact"] == len(pel_plan.evidence):
                    segment_status = "PRESENT"
                elif audit["postgres"]["absent"] == len(pel_plan.evidence):
                    segment_status = "ABSENT"
                else:
                    segment_status = "MIXED"
                result = safe_pel_summary(
                    pel_plan,
                    mode="PEL_AUDIT_READ_ONLY",
                    segment_status=segment_status,
                )
                result.update(
                    {
                        "redis_stream": audit["redis_stream"],
                        "redis_pel": audit["redis_pel"],
                        "postgres": audit["postgres"],
                    }
                )
                audit_by_meeting = {
                    item["meeting_id"]: item for item in audit["meetings"]
                }
                for meeting in result["meetings"]:
                    meeting.update(audit_by_meeting[meeting["meeting_id"]])
                _emit(result)
                return 0

            if result_path is None:
                _refuse("pel_apply_result_path_required")
            inserted_count, already_present_count = asyncio.run(
                run_pel_apply(
                    pel_plan,
                    redis_url=redis_url,
                    postgres_dsn=postgres_dsn,
                )
            )
            result = safe_pel_summary(
                pel_plan,
                mode="PEL_APPLY",
                segment_status="PRESENT",
            )
            result.update(
                {
                    "outcome": "APPLIED",
                    "inserted_count": inserted_count,
                    "already_present_count": already_present_count,
                    "redis_stream": {
                        "exact": len(pel_plan.evidence),
                        "absent": 0,
                        "conflict": 0,
                    },
                    "postgres": {
                        "present": len(pel_plan.evidence),
                        "absent": 0,
                        "conflict": 0,
                    },
                    "result_file": "WRITTEN",
                }
            )
            write_private_result_atomic(
                result_path,
                result,
                archive_root=args.archive,
            )
            _emit(result)
            return 0

        if args.result_path is not None and not args.apply:
            _refuse("result_path_only_valid_with_apply")
        if args.confirm_manifest_sha256 is not None and not args.apply:
            _refuse("confirmation_only_valid_with_apply")
        plan = build_recovery_plan(args.archive, args.expected_meeting_id)

        if args.apply:
            result_path = validate_apply_confirmation(
                plan,
                args.confirm_manifest_sha256,
                args.result_path,
            )
            preflight_private_result_path(result_path, archive_root=args.archive)
            postgres_dsn = _required_secret_from_environment(
                args.postgres_dsn_env, code="postgres_dsn_required"
            )
            inserted_count, already_present_count = asyncio.run(
                apply_recovery(plan, postgres_dsn)
            )
            statuses = {
                candidate.segment_id: "PRESENT" for candidate in plan.candidates
            }
            result = safe_plan_summary(plan, candidate_status=statuses, mode="APPLY")
            result.update(
                {
                    "outcome": "APPLIED",
                    "inserted_count": inserted_count,
                    "already_present_count": already_present_count,
                    "result_file": "WRITTEN",
                }
            )
            write_private_result_atomic(
                result_path,
                result,
                archive_root=args.archive,
            )
            _emit(result)
            return 0

        if args.live_check:
            postgres_dsn = _required_secret_from_environment(
                args.postgres_dsn_env, code="postgres_dsn_required"
            )
            live_result = asyncio.run(inspect_live_plan(plan, postgres_dsn))
            _emit(
                safe_plan_summary(
                    plan,
                    candidate_status=_candidate_statuses(live_result),
                )
            )
            return 0

        _emit(safe_plan_summary(plan))
        return 0
    except RecoveryRefusal as refusal:
        _emit(refusal.safe_dict(), stream=sys.stderr)
        return 2
    except Exception:
        _emit(
            {"status": "REFUSED", "code": "unexpected_internal_error"},
            stream=sys.stderr,
        )
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
