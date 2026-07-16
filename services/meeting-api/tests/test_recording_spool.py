"""Deterministic recording-spool durability tests (no live infrastructure)."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import HTTPException

from meeting_api import recordings as recordings_module
from meeting_api.models import MediaFile, Recording
from meeting_api.recording_spool import (
    CorruptSpoolEntry,
    RecordingChunk,
    RecordingSpool,
)
from meeting_api.storage import LocalStorageClient

from .conftest import (
    TEST_MEETING_ID,
    TEST_SESSION_UID,
    TEST_USER_ID,
    MockResult,
    make_meeting,
    make_session,
)
from .test_recordings_concurrent_chunks import _StatefulMockDB, _make_upload_call


class _CreateOnlyStorage:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.create_attempts = 0
        self.created_count = 0

    def upload_file_if_absent(
        self,
        path: str,
        data: bytes,
        content_type: str = "application/octet-stream",
    ) -> bool:
        self.create_attempts += 1
        if path in self.objects:
            return False
        self.objects[path] = bytes(data)
        self.created_count += 1
        return True

    def download_file(self, path: str) -> bytes:
        return self.objects[path]


class _UnavailableStorage(_CreateOnlyStorage):
    def upload_file_if_absent(
        self,
        path: str,
        data: bytes,
        content_type: str = "application/octet-stream",
    ) -> bool:
        raise ConnectionError("object storage unavailable")


class _WriteAheadAssertingStorage(_CreateOnlyStorage):
    def __init__(self, spool: RecordingSpool) -> None:
        super().__init__()
        self.spool = spool

    def upload_file_if_absent(
        self,
        path: str,
        data: bytes,
        content_type: str = "application/octet-stream",
    ) -> bool:
        assert self.spool.pending_dir.exists()
        assert len(list(self.spool.pending_dir.iterdir())) == 1
        return super().upload_file_if_absent(path, data, content_type)


class _SessionContext:
    def __init__(self, db: _StatefulMockDB) -> None:
        self.db = db

    async def __aenter__(self):
        return self.db

    async def __aexit__(self, exc_type, exc, traceback):
        return False


class _NormalizedMockDB:
    def __init__(self) -> None:
        self.recording: Recording | None = None
        self.media_file: MediaFile | None = None
        self.execute = AsyncMock(side_effect=self._execute)
        self.flush = AsyncMock()
        self.commit = AsyncMock(side_effect=self._commit)
        self.refresh = AsyncMock()
        self.rollback = AsyncMock()

    async def _execute(self, statement):
        sql = str(statement)
        if "FROM recordings" in sql:
            return MockResult([self.recording] if self.recording else [])
        if "FROM media_files" in sql:
            return MockResult([self.media_file] if self.media_file else [])
        return MockResult([])

    def add(self, value) -> None:
        if isinstance(value, Recording):
            self.recording = value
        elif isinstance(value, MediaFile):
            self.media_file = value

    async def _commit(self) -> None:
        if self.media_file is not None and self.media_file.id is None:
            self.media_file.id = 200_000_000_001


def _session_factory(db: _StatefulMockDB):
    return lambda: _SessionContext(db)


def _chunk(payload: bytes = b"recording-chunk") -> RecordingChunk:
    return RecordingChunk.create(
        payload=payload,
        meeting_id=TEST_MEETING_ID,
        user_id=TEST_USER_ID,
        recording_id=100_000_000_001,
        session_uid=TEST_SESSION_UID,
        media_type="audio",
        media_format="webm",
        duration_seconds=10.0,
        sample_rate=48_000,
        is_final=False,
        chunk_seq=7,
        storage_path=(
            f"recordings/{TEST_USER_ID}/100000000001/{TEST_SESSION_UID}/"
            "audio/000007.webm"
        ),
        storage_backend="minio",
        content_type="video/webm",
        metadata_mode="meeting_data",
        request_metadata={"channels": 1, "chunk_seq": 7, "is_final": False},
    )


def _only_pending_entry(spool: RecordingSpool):
    paths = list(spool.pending_dir.iterdir())
    assert len(paths) == 1
    return spool.load(paths[0])


def test_create_only_local_storage_never_overwrites(tmp_path: Path):
    storage = LocalStorageClient(str(tmp_path / "objects"))
    path = "recordings/5/100/session/audio/000000.webm"

    assert storage.upload_file_if_absent(path, b"original") is True
    assert storage.upload_file_if_absent(path, b"replacement") is False
    assert storage.download_file(path) == b"original"


def test_retry_reuses_first_write_ahead_recording_id_and_path(tmp_path: Path):
    payload = b"canonical-write-ahead"
    spool = RecordingSpool(tmp_path / "spool")
    first = _chunk(payload)
    retry = RecordingChunk.create(
        payload=payload,
        meeting_id=first.meeting_id,
        user_id=first.user_id,
        recording_id=first.recording_id + 1,
        session_uid=first.session_uid,
        media_type=first.media_type,
        media_format=first.media_format,
        duration_seconds=first.duration_seconds,
        sample_rate=first.sample_rate,
        is_final=first.is_final,
        chunk_seq=first.chunk_seq,
        storage_path="recordings/different/transient/path.webm",
        storage_backend=first.storage_backend,
        content_type=first.content_type,
        metadata_mode=first.metadata_mode,
        request_metadata=first.request_metadata,
    )

    assert first.receipt_id == retry.receipt_id
    spool.persist(first, payload)
    canonical = spool.persist(retry, payload)

    assert canonical.chunk.recording_id == first.recording_id
    assert canonical.chunk.storage_path == first.storage_path


@pytest.mark.asyncio
async def test_success_path_fsyncs_spool_before_object_storage(tmp_path: Path):
    meeting = make_meeting(data={})
    db = _StatefulMockDB(session=make_session(), meeting=meeting)
    spool = RecordingSpool(tmp_path / "spool", retry_base_seconds=0)
    storage = _WriteAheadAssertingStorage(spool)
    upload = _make_upload_call("audio", "webm")
    upload["is_final"] = False

    with (
        patch.object(recordings_module, "get_storage_client", return_value=storage),
        patch.object(recordings_module, "get_recording_spool", return_value=spool),
        patch.object(
            recordings_module,
            "get_recording_metadata_mode",
            return_value="meeting_data",
        ),
        patch.object(recordings_module.attributes, "flag_modified", MagicMock()),
    ):
        result = await recordings_module.internal_upload_recording(db=db, **upload)

    assert result["status"] == "in_progress"
    entry = _only_pending_entry(spool)
    assert storage.objects[entry.chunk.storage_path] == b"x" * 1024
    # Request handling never deletes the write-ahead source. Only replay may
    # acknowledge it after fresh object and metadata proofs.
    assert entry.payload_path.read_bytes() == b"x" * 1024


@pytest.mark.asyncio
async def test_spool_failure_prevents_object_store_side_effect(tmp_path: Path):
    meeting = make_meeting(data={})
    db = _StatefulMockDB(session=make_session(), meeting=meeting)
    spool = RecordingSpool(tmp_path / "spool")
    spool.persist = MagicMock(side_effect=OSError("simulated fsync failure"))
    storage = _CreateOnlyStorage()
    upload = _make_upload_call("audio", "webm")

    with (
        patch.object(recordings_module, "get_storage_client", return_value=storage),
        patch.object(recordings_module, "get_recording_spool", return_value=spool),
        patch.object(
            recordings_module,
            "get_recording_metadata_mode",
            return_value="meeting_data",
        ),
        pytest.raises(HTTPException) as raised,
    ):
        await recordings_module.internal_upload_recording(db=db, **upload)

    assert raised.value.status_code == 500
    assert storage.create_attempts == 0
    db.rollback.assert_awaited_once()


def test_storage_key_segments_are_single_safe_components():
    assert recordings_module._storage_key_segment(
        "teams/session\\part", "session_uid"
    ) == ("teams%2Fsession%5Cpart")
    with pytest.raises(HTTPException) as dot_segment:
        recordings_module._storage_key_segment("..", "session_uid")
    with pytest.raises(HTTPException) as control_character:
        recordings_module._storage_key_segment("audio\nvideo", "media_type")
    assert dot_segment.value.status_code == 422
    assert control_character.value.status_code == 422


@pytest.mark.parametrize(
    "directory_name",
    ["pending_dir", "tmp_dir", "failed_dir", "quarantine_dir"],
)
def test_recovery_is_blocked_by_every_identifiable_unresolved_spool_state(
    tmp_path: Path, directory_name: str
):
    spool = RecordingSpool(tmp_path / "spool")
    spool.persist(_chunk(), b"recording-chunk")
    source = next(spool.pending_dir.iterdir())
    destination_dir = getattr(spool, directory_name)
    if destination_dir != spool.pending_dir:
        source.rename(destination_dir / source.name)

    assert spool.has_pending_for_meeting(TEST_MEETING_ID) is True
    assert spool.has_pending_for_meeting(TEST_MEETING_ID + 1) is False


def test_damaged_quarantine_metadata_still_blocks_when_meeting_is_identifiable(
    tmp_path: Path,
):
    spool = RecordingSpool(tmp_path / "spool")
    spool.persist(_chunk(), b"recording-chunk")
    source = next(spool.pending_dir.iterdir())
    quarantined = spool.quarantine_dir / "damaged-source"
    source.rename(quarantined)
    (quarantined / "metadata.json").write_text(
        f'{{"meeting_id": {TEST_MEETING_ID}, "truncated":',
        encoding="utf-8",
    )

    assert spool.has_pending_for_meeting(TEST_MEETING_ID) is True


@pytest.mark.asyncio
async def test_minio_outage_is_accepted_after_atomic_spool_commit(tmp_path: Path):
    meeting = make_meeting(data={})
    db = _StatefulMockDB(session=make_session(), meeting=meeting)
    spool = RecordingSpool(tmp_path / "spool", retry_base_seconds=0)
    upload = _make_upload_call("audio", "webm")
    upload["is_final"] = False
    exact_metadata = {
        "session_uid": TEST_SESSION_UID,
        "media_type": "audio",
        "format": "webm",
        "duration_seconds": 12.5,
        "sample_rate": 48_000,
        "channels": 1,
        "is_final": False,
        "chunk_seq": 3,
    }
    upload["metadata"] = json.dumps(exact_metadata)

    with (
        patch.object(
            recordings_module, "get_storage_client", return_value=_UnavailableStorage()
        ),
        patch.object(recordings_module, "get_recording_spool", return_value=spool),
        patch.object(
            recordings_module,
            "get_recording_metadata_mode",
            return_value="meeting_data",
        ),
    ):
        result = await recordings_module.internal_upload_recording(db=db, **upload)

    assert result.status_code == 202
    result_body = json.loads(result.body)
    assert result_body["status"] == "spooled"
    assert result_body["spool_id"]
    entry = _only_pending_entry(spool)
    assert entry.payload_path.read_bytes() == b"x" * 1024
    assert entry.chunk.meeting_id == TEST_MEETING_ID
    assert entry.chunk.session_uid == TEST_SESSION_UID
    assert entry.chunk.chunk_seq == 3
    assert entry.chunk.media_type == "audio"
    assert entry.chunk.request_metadata == exact_metadata
    assert list(spool.tmp_dir.iterdir()) == []
    db.rollback.assert_awaited_once()
    assert db.commit.await_count == 0


@pytest.mark.asyncio
async def test_outage_chunks_share_stable_recording_prefix_and_return_202(
    tmp_path: Path,
):
    meeting = make_meeting(data={})
    db = _StatefulMockDB(session=make_session(), meeting=meeting)
    spool = RecordingSpool(tmp_path / "spool", retry_base_seconds=0)

    with (
        patch.object(
            recordings_module, "get_storage_client", return_value=_UnavailableStorage()
        ),
        patch.object(recordings_module, "get_recording_spool", return_value=spool),
        patch.object(
            recordings_module,
            "get_recording_metadata_mode",
            return_value="meeting_data",
        ),
    ):
        responses = []
        for sequence in (0, 1):
            upload = _make_upload_call("audio", "webm")
            upload["is_final"] = False
            upload["chunk_seq"] = sequence
            responses.append(
                await recordings_module.internal_upload_recording(db=db, **upload)
            )

    assert [response.status_code for response in responses] == [202, 202]
    entries = [spool.load(path) for path in sorted(spool.pending_dir.iterdir())]
    assert len(entries) == 2
    assert len({entry.chunk.recording_id for entry in entries}) == 1
    prefixes = {entry.chunk.storage_path.rsplit("/audio/", 1)[0] for entry in entries}
    assert len(prefixes) == 1


def test_logical_chunk_conflict_preserves_first_and_conflicting_bytes(
    tmp_path: Path,
):
    spool = RecordingSpool(tmp_path / "spool")
    original = _chunk(b"original")
    conflicting = _chunk(b"conflict")

    assert original.receipt_id == conflicting.receipt_id
    spool.persist(original, b"original")
    with pytest.raises(CorruptSpoolEntry, match="different content"):
        spool.persist(conflicting, b"conflict")

    assert _only_pending_entry(spool).payload_path.read_bytes() == b"original"
    assert [path.read_bytes() for path in spool.tmp_dir.rglob("payload.bin")] == [
        b"conflict"
    ]


@pytest.mark.asyncio
async def test_missing_session_chunk_is_retryable_not_acknowledged():
    db = MagicMock()
    db.execute = AsyncMock(return_value=MockResult([]))
    upload = _make_upload_call("audio", "webm")
    upload["is_final"] = False

    with pytest.raises(HTTPException) as raised:
        await recordings_module.internal_upload_recording(db=db, **upload)

    assert raised.value.status_code == 425
    assert "not ready" in raised.value.detail


@pytest.mark.asyncio
async def test_restart_replays_object_and_metadata_then_removes_source(tmp_path: Path):
    payload = b"restart-safe"
    chunk = _chunk(payload)
    first_process = RecordingSpool(tmp_path / "spool", retry_base_seconds=0)
    first_process.persist(chunk, payload)

    restarted = RecordingSpool(tmp_path / "spool", retry_base_seconds=0)
    storage = _CreateOnlyStorage()
    meeting = make_meeting(data={})
    db = _StatefulMockDB(session=make_session(), meeting=meeting)
    with patch.object(recordings_module.attributes, "flag_modified", MagicMock()):
        stats = await recordings_module.replay_recording_spool_once(
            spool=restarted,
            storage_factory=lambda: storage,
            session_factory=_session_factory(db),
        )

    assert stats == {
        "examined": 1,
        "succeeded": 1,
        "retried": 0,
        "failed": 0,
        "isolated": 0,
    }
    assert storage.objects[chunk.storage_path] == payload
    assert restarted.health()["pending_entries"] == 0
    media = meeting.data["recordings"][0]["media_files"][0]
    assert media["ingested_chunks"][str(chunk.chunk_seq)]["receipt_ids"] == [
        chunk.receipt_id
    ]


@pytest.mark.asyncio
async def test_replay_after_crash_is_idempotent(tmp_path: Path):
    payload = b"commit-before-ack"
    chunk = _chunk(payload)
    spool = RecordingSpool(tmp_path / "spool", retry_base_seconds=0)
    spool.persist(chunk, payload)
    storage = _CreateOnlyStorage()
    meeting = make_meeting(data={})
    db = _StatefulMockDB(session=make_session(), meeting=meeting)

    original_acknowledge = spool.acknowledge
    spool.acknowledge = MagicMock(
        side_effect=RuntimeError("simulated crash before ack")
    )
    with patch.object(recordings_module.attributes, "flag_modified", MagicMock()):
        first = await recordings_module.replay_recording_spool_once(
            spool=spool,
            storage_factory=lambda: storage,
            session_factory=_session_factory(db),
        )
    assert first["retried"] == 1
    assert spool.health()["pending_entries"] == 1

    spool.acknowledge = original_acknowledge
    with patch.object(recordings_module.attributes, "flag_modified", MagicMock()):
        second = await recordings_module.replay_recording_spool_once(
            spool=spool,
            storage_factory=lambda: storage,
            session_factory=_session_factory(db),
        )

    assert second["succeeded"] == 1
    media = meeting.data["recordings"][0]["media_files"][0]
    assert media["file_size_bytes"] == len(payload)
    assert media["chunk_count"] == 1
    assert len(media["ingested_chunks"]) == 1
    assert storage.created_count == 1
    assert storage.create_attempts == 2


@pytest.mark.asyncio
async def test_normalized_metadata_materialization_is_idempotent():
    payload = b"normalized-mode"
    base = _chunk(payload)
    chunk = RecordingChunk.create(
        payload=payload,
        meeting_id=base.meeting_id,
        user_id=base.user_id,
        recording_id=base.recording_id,
        session_uid=base.session_uid,
        media_type=base.media_type,
        media_format=base.media_format,
        duration_seconds=base.duration_seconds,
        sample_rate=base.sample_rate,
        is_final=base.is_final,
        chunk_seq=base.chunk_seq,
        storage_path=base.storage_path,
        storage_backend=base.storage_backend,
        content_type=base.content_type,
        metadata_mode="db",
        request_metadata=base.request_metadata,
    )
    db = _NormalizedMockDB()

    await recordings_module._materialize_recording_chunk(db, chunk)
    await recordings_module._materialize_recording_chunk(db, chunk)

    assert db.recording is not None
    assert db.media_file is not None
    assert db.media_file.file_size_bytes == len(payload)
    assert db.media_file.extra_metadata["chunk_count"] == 1
    history = db.media_file.extra_metadata["ingested_chunks"]
    assert history[str(chunk.chunk_seq)]["receipt_ids"] == [chunk.receipt_id]
    assert await recordings_module._verify_recording_chunk(db, chunk) is True


@pytest.mark.asyncio
async def test_partial_and_corrupt_entries_are_isolated_without_blocking(
    tmp_path: Path,
):
    payload = b"valid"
    chunk = _chunk(payload)
    spool = RecordingSpool(tmp_path / "spool", retry_base_seconds=0)
    spool.persist(chunk, payload)

    partial = spool.tmp_dir / "interrupted"
    partial.mkdir()
    (partial / "payload.bin").write_bytes(b"partial-user-bytes")
    assert spool.recover_startup_partials() == 1

    corrupt = spool.pending_dir / ("f" * 64)
    corrupt.mkdir()
    (corrupt / "payload.bin").write_bytes(b"corrupt-user-bytes")
    (corrupt / "metadata.json").write_text("{not-json", encoding="utf-8")
    (corrupt / "state.json").write_text("{}", encoding="utf-8")

    materialized: list[str] = []

    async def materialize(replayed: RecordingChunk):
        materialized.append(replayed.receipt_id)

    async def verify(replayed: RecordingChunk) -> bool:
        return replayed.receipt_id in materialized

    stats = await spool.replay_once(
        storage_factory=lambda: _CreateOnlyStorage(),
        materialize=materialize,
        verify_metadata=verify,
    )

    assert stats["succeeded"] == 1
    assert stats["isolated"] == 1
    assert spool.health()["quarantined_entries"] == 2
    quarantined_payloads = [
        path.read_bytes() for path in spool.quarantine_dir.rglob("payload.bin")
    ]
    assert b"partial-user-bytes" in quarantined_payloads
    assert b"corrupt-user-bytes" in quarantined_payloads


@pytest.mark.asyncio
async def test_source_is_preserved_when_metadata_proof_fails(tmp_path: Path):
    payload = b"do-not-delete"
    chunk = _chunk(payload)
    spool = RecordingSpool(
        tmp_path / "spool",
        max_attempts=2,
        retry_base_seconds=0,
    )
    spool.persist(chunk, payload)
    storage = _CreateOnlyStorage()

    async def materialize(_chunk: RecordingChunk):
        return None

    async def cannot_verify(_chunk: RecordingChunk) -> bool:
        return False

    first = await spool.replay_once(
        storage_factory=lambda: storage,
        materialize=materialize,
        verify_metadata=cannot_verify,
    )
    assert first["retried"] == 1
    assert _only_pending_entry(spool).payload_path.read_bytes() == payload

    second = await spool.replay_once(
        storage_factory=lambda: storage,
        materialize=materialize,
        verify_metadata=cannot_verify,
    )
    assert second["failed"] == 1
    assert spool.health()["pending_entries"] == 0
    assert spool.health()["failed_entries"] == 1
    failed_payloads = [
        path.read_bytes() for path in spool.failed_dir.rglob("payload.bin")
    ]
    assert failed_payloads == [payload]
    assert storage.objects[chunk.storage_path] == payload


@pytest.mark.asyncio
async def test_health_endpoint_reports_actionable_backlog(client, tmp_path: Path):
    payload = b"health-backlog"
    spool = RecordingSpool(tmp_path / "spool")
    spool.persist(_chunk(payload), payload)

    with patch("meeting_api.main.get_recording_spool", return_value=spool):
        response = await client.get("/health/recording-spool")

    assert response.status_code == 503
    body = response.json()
    assert body["status"] == "degraded"
    assert body["pending_entries"] == 1
    assert body["pending_bytes"] == len(payload)
    assert body["failed_entries"] == 0
    assert body["quarantined_entries"] == 0
    assert "spool_dir" not in body
    assert str(tmp_path) not in response.text
