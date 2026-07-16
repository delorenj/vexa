"""Durable local spool for recording chunks awaiting object storage.

Each accepted spool entry is an atomically-renamed directory containing an
immutable metadata document, the exact bytes, and separately mutable retry
state.  The directory is removed only after object bytes and database metadata
have both been verified.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import shutil
import time
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable, Optional

from .storage import StorageClient


SCHEMA_VERSION = 1
DEFAULT_ROOT = "/data/recordings/meeting-api-spool"


class CorruptSpoolEntry(ValueError):
    """A committed spool directory cannot be trusted for replay."""


class RecordingObjectConflict(RuntimeError):
    """The destination key exists with bytes different from this chunk."""


class DurabilityVerificationError(RuntimeError):
    """A replay write completed but could not be proven durable."""


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _canonical_json(value: Any) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")


@dataclass(frozen=True)
class RecordingChunk:
    """Exact normalized metadata needed to replay one accepted chunk."""

    schema_version: int
    receipt_id: str
    accepted_at: str
    meeting_id: int
    user_id: int
    recording_id: int
    session_uid: str
    media_type: str
    media_format: str
    duration_seconds: Optional[float]
    sample_rate: Optional[int]
    is_final: bool
    chunk_seq: int
    storage_path: str
    storage_backend: str
    content_type: str
    file_size_bytes: int
    payload_sha256: str
    metadata_mode: str
    request_metadata: dict[str, Any]

    @staticmethod
    def _receipt_fields(values: dict[str, Any]) -> dict[str, Any]:
        # The receipt identifies the caller's logical chunk slot, not its
        # bytes. This makes a same-sequence/different-payload retry collide in
        # the spool before it can create an alternate object. Rolled-back
        # recording IDs and regenerated storage paths are intentionally not
        # part of the identity.
        return {
            key: values[key]
            for key in (
                "schema_version",
                "meeting_id",
                "user_id",
                "session_uid",
                "media_type",
                "chunk_seq",
            )
        }

    @staticmethod
    def _content_fields(values: dict[str, Any]) -> dict[str, Any]:
        """Fields that must be identical when one logical receipt retries."""
        return {
            key: values[key]
            for key in (
                "schema_version",
                "meeting_id",
                "user_id",
                "session_uid",
                "media_type",
                "media_format",
                "duration_seconds",
                "sample_rate",
                "is_final",
                "chunk_seq",
                "storage_backend",
                "content_type",
                "file_size_bytes",
                "payload_sha256",
                "metadata_mode",
                "request_metadata",
            )
        }

    @classmethod
    def create(
        cls,
        *,
        payload: bytes,
        meeting_id: int,
        user_id: int,
        recording_id: int,
        session_uid: str,
        media_type: str,
        media_format: str,
        duration_seconds: Optional[float],
        sample_rate: Optional[int],
        is_final: bool,
        chunk_seq: int,
        storage_path: str,
        storage_backend: str,
        content_type: str,
        metadata_mode: str,
        request_metadata: Optional[dict[str, Any]] = None,
    ) -> "RecordingChunk":
        values: dict[str, Any] = {
            "schema_version": SCHEMA_VERSION,
            "accepted_at": _utc_now(),
            "meeting_id": int(meeting_id),
            "user_id": int(user_id),
            "recording_id": int(recording_id),
            "session_uid": session_uid,
            "media_type": media_type,
            "media_format": media_format,
            "duration_seconds": duration_seconds,
            "sample_rate": sample_rate,
            "is_final": bool(is_final),
            "chunk_seq": int(chunk_seq),
            "storage_path": storage_path,
            "storage_backend": storage_backend,
            "content_type": content_type,
            "file_size_bytes": len(payload),
            "payload_sha256": _sha256(payload),
            "metadata_mode": metadata_mode,
            "request_metadata": dict(request_metadata or {}),
        }
        values["receipt_id"] = hashlib.sha256(
            _canonical_json(cls._receipt_fields(values))
        ).hexdigest()
        return cls(**values)

    @classmethod
    def from_dict(cls, raw: Any) -> "RecordingChunk":
        if not isinstance(raw, dict):
            raise CorruptSpoolEntry("metadata must be a JSON object")

        required = set(cls.__dataclass_fields__)
        missing = sorted(required - set(raw))
        if missing:
            raise CorruptSpoolEntry(f"metadata missing fields: {', '.join(missing)}")
        if raw.get("schema_version") != SCHEMA_VERSION:
            raise CorruptSpoolEntry("unsupported metadata schema_version")
        if not isinstance(raw.get("is_final"), bool):
            raise CorruptSpoolEntry("is_final must be a boolean")
        if not isinstance(raw.get("request_metadata"), dict):
            raise CorruptSpoolEntry("request_metadata must be an object")

        try:
            chunk = cls(
                schema_version=SCHEMA_VERSION,
                receipt_id=str(raw["receipt_id"]),
                accepted_at=str(raw["accepted_at"]),
                meeting_id=int(raw["meeting_id"]),
                user_id=int(raw["user_id"]),
                recording_id=int(raw["recording_id"]),
                session_uid=str(raw["session_uid"]),
                media_type=str(raw["media_type"]),
                media_format=str(raw["media_format"]),
                duration_seconds=(
                    None
                    if raw["duration_seconds"] is None
                    else float(raw["duration_seconds"])
                ),
                sample_rate=(
                    None if raw["sample_rate"] is None else int(raw["sample_rate"])
                ),
                is_final=raw["is_final"],
                chunk_seq=int(raw["chunk_seq"]),
                storage_path=str(raw["storage_path"]),
                storage_backend=str(raw["storage_backend"]),
                content_type=str(raw["content_type"]),
                file_size_bytes=int(raw["file_size_bytes"]),
                payload_sha256=str(raw["payload_sha256"]),
                metadata_mode=str(raw["metadata_mode"]),
                request_metadata=dict(raw["request_metadata"]),
            )
        except (TypeError, ValueError, OverflowError) as exc:
            raise CorruptSpoolEntry("metadata field has invalid type") from exc

        if not chunk.session_uid or not chunk.media_type or not chunk.media_format:
            raise CorruptSpoolEntry("session and media identifiers must be non-empty")
        if not chunk.storage_path or chunk.file_size_bytes < 0:
            raise CorruptSpoolEntry("storage path or file size is invalid")
        if len(chunk.payload_sha256) != 64 or len(chunk.receipt_id) != 64:
            raise CorruptSpoolEntry("checksum or receipt has invalid length")
        expected_receipt = hashlib.sha256(
            _canonical_json(cls._receipt_fields(asdict(chunk)))
        ).hexdigest()
        if chunk.receipt_id != expected_receipt:
            raise CorruptSpoolEntry("metadata receipt checksum mismatch")
        return chunk

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ReplayState:
    attempts: int = 0
    next_attempt_at: float = 0.0
    last_attempt_at: Optional[str] = None
    last_error_type: Optional[str] = None
    last_error: Optional[str] = None

    @classmethod
    def from_dict(cls, raw: Any) -> "ReplayState":
        if not isinstance(raw, dict):
            raise CorruptSpoolEntry("retry state must be a JSON object")
        try:
            state = cls(
                attempts=int(raw.get("attempts", 0)),
                next_attempt_at=float(raw.get("next_attempt_at", 0.0)),
                last_attempt_at=raw.get("last_attempt_at"),
                last_error_type=raw.get("last_error_type"),
                last_error=raw.get("last_error"),
            )
        except (TypeError, ValueError, OverflowError) as exc:
            raise CorruptSpoolEntry("retry state has invalid type") from exc
        if state.attempts < 0 or state.next_attempt_at < 0:
            raise CorruptSpoolEntry("retry state cannot be negative")
        return state

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class SpoolEntry:
    path: Path
    chunk: RecordingChunk
    state: ReplayState

    @property
    def payload_path(self) -> Path:
        return self.path / "payload.bin"


class RecordingSpool:
    """Filesystem owner for atomic spool persistence and bounded replay."""

    def __init__(
        self,
        root: Optional[os.PathLike[str] | str] = None,
        *,
        max_attempts: Optional[int] = None,
        batch_size: Optional[int] = None,
        retry_base_seconds: Optional[float] = None,
        retry_max_seconds: Optional[float] = None,
    ) -> None:
        configured_root = (
            root if root is not None else os.getenv("RECORDING_SPOOL_DIR", DEFAULT_ROOT)
        )
        self.root = Path(configured_root)
        self.max_attempts = max(
            1,
            max_attempts
            if max_attempts is not None
            else int(os.getenv("RECORDING_SPOOL_MAX_ATTEMPTS", "12")),
        )
        self.batch_size = max(
            1,
            batch_size
            if batch_size is not None
            else int(os.getenv("RECORDING_SPOOL_BATCH_SIZE", "25")),
        )
        self.retry_base_seconds = max(
            0.0,
            retry_base_seconds
            if retry_base_seconds is not None
            else float(os.getenv("RECORDING_SPOOL_RETRY_BASE_SECONDS", "5")),
        )
        self.retry_max_seconds = max(
            self.retry_base_seconds,
            retry_max_seconds
            if retry_max_seconds is not None
            else float(os.getenv("RECORDING_SPOOL_RETRY_MAX_SECONDS", "300")),
        )
        self.last_replay_at: Optional[str] = None
        self.last_replay_result: dict[str, int] = {}
        self.last_error_type: Optional[str] = None

    @property
    def pending_dir(self) -> Path:
        return self.root / "pending"

    @property
    def tmp_dir(self) -> Path:
        return self.root / "tmp"

    @property
    def failed_dir(self) -> Path:
        return self.root / "failed"

    @property
    def quarantine_dir(self) -> Path:
        return self.root / "quarantine"

    @staticmethod
    def _fsync_dir(path: Path) -> None:
        fd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    @classmethod
    def _write_new_file(cls, path: Path, data: bytes) -> None:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())

    @classmethod
    def _replace_json(cls, path: Path, value: dict[str, Any]) -> None:
        temp = path.parent / f".{path.name}.{uuid.uuid4().hex}.tmp"
        cls._write_new_file(temp, _canonical_json(value))
        os.replace(temp, path)
        cls._fsync_dir(path.parent)

    def _ensure_layout(self) -> None:
        root_existed = self.root.exists()
        self.root.mkdir(parents=True, exist_ok=True)
        if not root_existed:
            self._fsync_dir(self.root.parent)
        for path in (
            self.pending_dir,
            self.tmp_dir,
            self.failed_dir,
            self.quarantine_dir,
        ):
            path.mkdir(exist_ok=True)
        self._fsync_dir(self.root)

    def persist(self, chunk: RecordingChunk, payload: bytes) -> SpoolEntry:
        """Durably commit bytes and metadata as one visible spool entry."""
        if (
            len(payload) != chunk.file_size_bytes
            or _sha256(payload) != chunk.payload_sha256
        ):
            raise ValueError("payload does not match recording chunk metadata")

        self._ensure_layout()
        temp = self.tmp_dir / uuid.uuid4().hex
        temp.mkdir(mode=0o700)
        try:
            self._write_new_file(temp / "payload.bin", payload)
            self._write_new_file(
                temp / "metadata.json", _canonical_json(chunk.to_dict())
            )
            self._write_new_file(
                temp / "state.json",
                _canonical_json(ReplayState().to_dict()),
            )
            self._fsync_dir(temp)

            target = self.pending_dir / chunk.receipt_id
            try:
                os.rename(temp, target)
                self._fsync_dir(self.pending_dir)
                self._fsync_dir(self.tmp_dir)
            except OSError:
                if not target.exists():
                    raise
                existing = self.load(target)
                if existing.chunk.receipt_id != chunk.receipt_id or _canonical_json(
                    RecordingChunk._content_fields(asdict(existing.chunk))
                ) != _canonical_json(RecordingChunk._content_fields(asdict(chunk))):
                    raise CorruptSpoolEntry(
                        "logical recording chunk retried with different content"
                    )
                shutil.rmtree(temp)
                self._fsync_dir(self.tmp_dir)
                return existing
            return self.load(target)
        except Exception:
            # Keep incomplete source bytes for startup isolation and operator
            # inspection. Atomic visibility is provided by the rename above;
            # replay never scans this temporary directory.
            raise

    def load(self, path: Path) -> SpoolEntry:
        try:
            metadata_raw = json.loads((path / "metadata.json").read_text("utf-8"))
            state_raw = json.loads((path / "state.json").read_text("utf-8"))
            chunk = RecordingChunk.from_dict(metadata_raw)
            state = ReplayState.from_dict(state_raw)
            payload_path = path / "payload.bin"
            payload_size = payload_path.stat().st_size
            if payload_size != chunk.file_size_bytes:
                raise CorruptSpoolEntry("payload size mismatch")
            digest = hashlib.sha256()
            with payload_path.open("rb") as handle:
                for block in iter(lambda: handle.read(1024 * 1024), b""):
                    digest.update(block)
            if digest.hexdigest() != chunk.payload_sha256:
                raise CorruptSpoolEntry("payload checksum mismatch")
            if path.name != chunk.receipt_id:
                raise CorruptSpoolEntry("spool directory does not match receipt")
            return SpoolEntry(path=path, chunk=chunk, state=state)
        except CorruptSpoolEntry:
            raise
        except (OSError, json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise CorruptSpoolEntry(
                f"unreadable spool entry: {type(exc).__name__}"
            ) from exc

    def _move_preserving_source(
        self, path: Path, destination: Path, reason: str
    ) -> Path:
        destination.mkdir(parents=True, exist_ok=True)
        target = destination / f"{path.name}-{uuid.uuid4().hex[:12]}"
        if path.is_dir():
            os.rename(path, target)
        else:
            target.mkdir(mode=0o700)
            os.rename(path, target / "source")
            self._fsync_dir(target)
        self._fsync_dir(destination)
        self._replace_json(
            target / "failure.json",
            {"isolated_at": _utc_now(), "reason": reason[:1000]},
        )
        return target

    def recover_startup_partials(self) -> int:
        """Isolate pre-startup temporary entries without deleting their bytes."""
        if not self.tmp_dir.exists():
            return 0
        isolated = 0
        self.quarantine_dir.mkdir(parents=True, exist_ok=True)
        for path in sorted(self.tmp_dir.iterdir()):
            self._move_preserving_source(
                path,
                self.quarantine_dir,
                "partial spool entry left by interrupted atomic persist",
            )
            isolated += 1
        return isolated

    def ready_entries(
        self, *, now: Optional[float] = None
    ) -> tuple[list[SpoolEntry], int]:
        if not self.pending_dir.exists():
            return [], 0
        now = time.time() if now is None else now
        ready: list[SpoolEntry] = []
        isolated = 0
        for path in sorted(self.pending_dir.iterdir()):
            if len(ready) >= self.batch_size:
                break
            try:
                if not path.is_dir():
                    raise CorruptSpoolEntry("pending entry is not a directory")
                entry = self.load(path)
            except CorruptSpoolEntry as exc:
                self._move_preserving_source(path, self.quarantine_dir, str(exc))
                isolated += 1
                continue
            if entry.state.next_attempt_at <= now:
                ready.append(entry)
        return ready, isolated

    def record_failure(self, entry: SpoolEntry, exc: Exception) -> bool:
        attempts = entry.state.attempts + 1
        safe_message = " ".join(str(exc).split())[:1000]
        state = ReplayState(
            attempts=attempts,
            next_attempt_at=time.time()
            + min(
                self.retry_max_seconds,
                self.retry_base_seconds * (2 ** max(0, attempts - 1)),
            ),
            last_attempt_at=_utc_now(),
            last_error_type=type(exc).__name__,
            last_error=safe_message,
        )
        self._replace_json(entry.path / "state.json", state.to_dict())
        if attempts < self.max_attempts:
            return False
        self._move_preserving_source(
            entry.path,
            self.failed_dir,
            f"automatic retry budget exhausted after {attempts} attempts: "
            f"{type(exc).__name__}",
        )
        return True

    def acknowledge(self, entry: SpoolEntry) -> None:
        """Remove only a fully verified spool copy, never object-store media."""
        if entry.path.parent != self.pending_dir:
            raise ValueError("refusing to acknowledge path outside pending spool")
        shutil.rmtree(entry.path)
        self._fsync_dir(self.pending_dir)

    @staticmethod
    def _entry_count(path: Path) -> int:
        if not path.exists():
            return 0
        return sum(1 for _ in path.iterdir())

    def has_pending_for_meeting(self, meeting_id: int) -> bool:
        """Return whether unresolved bytes for ``meeting_id`` still exist.

        The recovery worker must not build/transcribe a master while a chunk is
        pending, interrupted, failed, or quarantined.  This is intentionally
        read-only: every source remains preserved for replay or operator
        recovery.  A best-effort text fallback recognizes a meeting id in
        damaged metadata so corruption cannot make an incomplete recording
        appear ready.
        """
        expected_id = int(meeting_id)
        for directory in (
            self.pending_dir,
            self.tmp_dir,
            self.failed_dir,
            self.quarantine_dir,
        ):
            if not directory.exists():
                continue
            for metadata_path in directory.rglob("metadata.json"):
                if not metadata_path.is_file():
                    continue
                try:
                    raw_text = metadata_path.read_text("utf-8")
                except (OSError, UnicodeDecodeError):
                    continue

                try:
                    raw = json.loads(raw_text)
                    raw_meeting_id = (
                        raw.get("meeting_id") if isinstance(raw, dict) else None
                    )
                    if (
                        isinstance(raw_meeting_id, (int, str))
                        and not isinstance(raw_meeting_id, bool)
                        and int(raw_meeting_id) == expected_id
                    ):
                        return True
                except (
                    TypeError,
                    ValueError,
                    json.JSONDecodeError,
                ):
                    pass

                # Metadata can be truncated after the immutable meeting id was
                # written.  Match only the JSON field syntax and an integer;
                # never infer an id from a filename or arbitrary payload bytes.
                match = re.search(r'"meeting_id"\s*:\s*"?(\d+)"?', raw_text)
                if match is not None and int(match.group(1)) == expected_id:
                    return True
        return False

    def health(self) -> dict[str, Any]:
        pending_count = self._entry_count(self.pending_dir)
        failed_count = self._entry_count(self.failed_dir)
        quarantined_count = self._entry_count(self.quarantine_dir)
        pending_bytes = 0
        oldest_mtime: Optional[float] = None
        if self.pending_dir.exists():
            for path in self.pending_dir.iterdir():
                try:
                    payload = path / "payload.bin"
                    pending_bytes += payload.stat().st_size
                    mtime = path.stat().st_mtime
                    oldest_mtime = (
                        mtime if oldest_mtime is None else min(oldest_mtime, mtime)
                    )
                except OSError:
                    continue
        backlog = pending_count + failed_count + quarantined_count
        return {
            "status": "ok" if backlog == 0 else "degraded",
            "pending_entries": pending_count,
            "pending_bytes": pending_bytes,
            "failed_entries": failed_count,
            "quarantined_entries": quarantined_count,
            "oldest_pending_age_seconds": (
                None
                if oldest_mtime is None
                else max(0, int(time.time() - oldest_mtime))
            ),
            "max_attempts": self.max_attempts,
            "batch_size": self.batch_size,
            "last_replay_at": self.last_replay_at,
            "last_replay_result": dict(self.last_replay_result),
            "last_error_type": self.last_error_type,
        }

    async def replay_once(
        self,
        *,
        storage_factory: Callable[[], StorageClient],
        materialize: Callable[[RecordingChunk], Awaitable[Any]],
        verify_metadata: Callable[[RecordingChunk], Awaitable[bool]],
        now: Optional[float] = None,
    ) -> dict[str, int]:
        """Run one bounded replay pass and preserve every unproven source."""
        entries, isolated = self.ready_entries(now=now)
        stats = {
            "examined": len(entries),
            "succeeded": 0,
            "retried": 0,
            "failed": 0,
            "isolated": isolated,
        }
        self.last_replay_at = _utc_now()
        self.last_error_type = None

        for entry in entries:
            try:
                payload = entry.payload_path.read_bytes()
                storage = storage_factory()
                await asyncio.to_thread(
                    ensure_recording_object,
                    storage,
                    entry.chunk,
                    payload,
                )
                await asyncio.to_thread(verify_recording_object, storage, entry.chunk)
                await materialize(entry.chunk)
                if not await verify_metadata(entry.chunk):
                    raise DurabilityVerificationError(
                        "database receipt was not visible after commit"
                    )
                # Prove the object still contains the exact bytes after the
                # independently committed database transaction.
                await asyncio.to_thread(verify_recording_object, storage, entry.chunk)
                self.acknowledge(entry)
                stats["succeeded"] += 1
            except Exception as exc:
                self.last_error_type = type(exc).__name__
                terminal = self.record_failure(entry, exc)
                stats["failed" if terminal else "retried"] += 1

        self.last_replay_result = stats
        return stats


def ensure_recording_object(
    storage: StorageClient,
    chunk: RecordingChunk,
    payload: bytes,
) -> bool:
    """Create a recording object once or prove an existing object identical."""
    if (
        len(payload) != chunk.file_size_bytes
        or _sha256(payload) != chunk.payload_sha256
    ):
        raise DurabilityVerificationError(
            "payload changed before object materialization"
        )
    created = storage.upload_file_if_absent(
        chunk.storage_path,
        payload,
        content_type=chunk.content_type,
    )
    if not created:
        verify_recording_object(storage, chunk)
    return created


def verify_recording_object(storage: StorageClient, chunk: RecordingChunk) -> None:
    data = storage.download_file(chunk.storage_path)
    if len(data) != chunk.file_size_bytes or _sha256(data) != chunk.payload_sha256:
        raise RecordingObjectConflict(
            "destination recording object exists with different bytes"
        )
