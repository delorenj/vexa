"""Offline deterministic coverage for durable final-transcript recovery."""

from __future__ import annotations

import asyncio
import copy
from datetime import datetime, timezone
from typing import Any
from unittest.mock import AsyncMock, patch

import httpx
import pytest

from meeting_api import deferred_transcription as deferred
from meeting_api.models import Meeting, Recording, Transcription

from .conftest import TEST_MEETING_ID, TEST_SESSION_UID, TEST_USER_ID


class Result:
    def __init__(self, *, items=None, scalar_value=None, rows=None):
        self.items = list(items or [])
        self.scalar_value = scalar_value
        self.rows = list(rows or [])

    def scalars(self):
        return self

    def first(self):
        if self.rows:
            return self.rows[0]
        return self.items[0] if self.items else None

    def all(self):
        return list(self.items)

    def scalar(self):
        return self.scalar_value

    def fetchall(self):
        return list(self.rows)


class MemoryDatabase:
    """Small transaction-aware store for the service's SQLAlchemy contract."""

    def __init__(self, meeting: Meeting, transcripts=None):
        self.meeting = meeting
        self.transcripts = list(transcripts or [])
        self.recordings: list[Recording] = []
        self.media_files: list[Any] = []
        self.lock = asyncio.Lock()
        self.fail_next_commit = False

    def __call__(self):
        return MemorySession(self)


class MemorySession:
    def __init__(self, store: MemoryDatabase):
        self.store = store
        self.pending_transcripts: list[Transcription] = []
        self.locked = False
        self.committed = False
        self.snapshot = None

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        if self.locked:
            if not self.committed and self.snapshot is not None:
                self.store.meeting.data = copy.deepcopy(self.snapshot)
            self.store.lock.release()
            self.locked = False

    async def execute(self, statement, params=None):
        sql = str(statement)
        if "count(transcriptions.id)" in sql:
            return Result(scalar_value=len(self.store.transcripts))
        if "FROM meetings" in sql:
            if "FOR UPDATE" in sql and not self.locked:
                await self.store.lock.acquire()
                self.locked = True
                self.snapshot = copy.deepcopy(self.store.meeting.data)
            return Result(items=[self.store.meeting])
        if "FROM recordings" in sql:
            return Result(items=self.store.recordings)
        if "FROM media_files" in sql:
            return Result(items=self.store.media_files)
        raise AssertionError(f"Unexpected statement: {sql}")

    async def get(self, model, object_id):
        if model is Meeting and object_id == self.store.meeting.id:
            return self.store.meeting
        return None

    def add(self, value):
        if isinstance(value, Transcription):
            self.pending_transcripts.append(value)

    async def flush(self):
        identifiers = [item.segment_id for item in self.store.transcripts]
        identifiers.extend(item.segment_id for item in self.pending_transcripts)
        if len(identifiers) != len(set(identifiers)):
            raise RuntimeError("duplicate deterministic segment id")

    async def commit(self):
        if self.store.fail_next_commit:
            self.store.fail_next_commit = False
            raise RuntimeError("simulated commit interruption")
        self.store.transcripts.extend(self.pending_transcripts)
        self.pending_transcripts.clear()
        self.committed = True
        if self.locked:
            self.store.lock.release()
            self.locked = False

    async def rollback(self):
        self.pending_transcripts.clear()
        if self.snapshot is not None:
            self.store.meeting.data = copy.deepcopy(self.snapshot)
        if self.locked:
            self.store.lock.release()
            self.locked = False


class NoPendingSpool:
    def has_pending_for_meeting(self, _meeting_id):
        return False


class PendingSpool:
    def has_pending_for_meeting(self, _meeting_id):
        return True


class ReadOnlyStorage:
    def __init__(self, payload: bytes):
        self.payload = payload
        self.downloads = 0

    def file_exists(self, _path):
        return True

    def download_file(self, _path):
        self.downloads += 1
        return self.payload


def completed_meeting(*, with_recording=True) -> Meeting:
    data: dict[str, Any] = {
        "transcribe_enabled": True,
        "speaker_events": [
            {
                "participant_name": "Speaker A",
                "event_type": "SPEAKER_START",
                "relative_timestamp_ms": 0,
            },
            {
                "participant_name": "Speaker A",
                "event_type": "SPEAKER_END",
                "relative_timestamp_ms": 1500,
            },
        ],
    }
    if with_recording:
        data["recordings"] = [
            {
                "id": 100_000_000_001,
                "status": "completed",
                "session_uid": TEST_SESSION_UID,
                "media_files": [
                    {
                        "id": 100_000_000_002,
                        "type": "audio",
                        "format": "wav",
                        "storage_backend": "local",
                        "storage_path": (
                            "recordings/5/100000000001/sess-abc123/audio/master.wav"
                        ),
                        "is_final": True,
                    }
                ],
            }
        ]
    return Meeting(
        id=TEST_MEETING_ID,
        user_id=TEST_USER_ID,
        platform="google_meet",
        platform_specific_id="abc-defg-hij",
        status="failed",
        data=data,
    )


def response_factory(status_code: int, payload: dict[str, Any]):
    def handler(request: httpx.Request):
        return httpx.Response(status_code, json=payload, request=request)

    def factory():
        return httpx.AsyncClient(transport=httpx.MockTransport(handler))

    return factory


def raw_response_factory(status_code: int, payload: bytes):
    def handler(request: httpx.Request):
        return httpx.Response(status_code, content=payload, request=request)

    def factory():
        return httpx.AsyncClient(transport=httpx.MockTransport(handler))

    return factory


def asr_payload():
    return {
        "language": "en",
        "segments": [
            {"start": 0.0, "end": 1.0, "text": "segment one"},
            {"start": 1.0, "end": 2.0, "text": "segment two"},
        ],
    }


async def no_op_finalizer(_meeting_id, _db):
    return None


@pytest.fixture(autouse=True)
def configured_asr(monkeypatch):
    monkeypatch.setenv(
        "TRANSCRIPTION_SERVICE_URL", "http://transcription.test/v1/audio/transcriptions"
    )
    # Most service tests exercise the attempt itself.  The dedicated barrier
    # test below restores a non-zero grace and verifies its durable timing.
    monkeypatch.setattr(deferred, "INITIAL_GRACE_SECONDS", 0.0)


@pytest.mark.asyncio
async def test_post_meeting_zero_output_recovers_complete_final_batch(monkeypatch):
    meeting = completed_meeting()
    store = MemoryDatabase(meeting)
    storage = ReadOnlyStorage(b"RIFF\x00\x00\x00\x00WAVE")
    monkeypatch.setattr(deferred, "get_recording_spool", lambda: NoPendingSpool())

    result = await deferred.request_deferred_transcription(
        TEST_MEETING_ID,
        trigger="post_meeting",
        session_factory=store,
        storage_factory=lambda _backend: storage,
        client_factory=response_factory(200, asr_payload()),
        finalize_master=no_op_finalizer,
    )

    assert result.status == "succeeded"
    assert result.segment_count == 2
    assert len(store.transcripts) == 2
    assert {item.session_uid for item in store.transcripts} == {TEST_SESSION_UID}
    assert {item.language for item in store.transcripts} == {"en"}
    assert {item.speaker for item in store.transcripts} == {"Speaker A"}
    assert all(
        item.segment_id.startswith("deferred-final:v1:") for item in store.transcripts
    )
    state = meeting.data[deferred.STATE_KEY]
    assert state["source"] == deferred.SOURCE_MARKER
    assert state["session_uid"] == TEST_SESSION_UID
    assert meeting.data["transcription_source"] == deferred.SOURCE_MARKER
    assert storage.downloads == 1


@pytest.mark.asyncio
async def test_existing_transcript_is_skipped_without_touching_media(monkeypatch):
    meeting = completed_meeting()
    existing = Transcription(
        meeting_id=TEST_MEETING_ID,
        start_time=0,
        end_time=1,
        text="existing",
        segment_id="live:1",
    )
    store = MemoryDatabase(meeting, transcripts=[existing])
    prepare = AsyncMock()
    monkeypatch.setattr(deferred, "_prepare_batch", prepare)

    result = await deferred.request_deferred_transcription(
        TEST_MEETING_ID,
        trigger="post_meeting",
        session_factory=store,
    )

    assert result.status == "skipped"
    assert result.outcome == "existing_transcript"
    assert store.transcripts == [existing]
    prepare.assert_not_awaited()
    state = meeting.data[deferred.STATE_KEY]
    assert state["status"] == deferred.STATUS_SUCCEEDED
    assert state["outcome"] == "skipped_existing_transcript"
    assert state["existing_segment_count"] == 1
    assert state["completed_at"]
    assert state["claim_token"] is None

    repeated = await deferred.request_deferred_transcription(
        TEST_MEETING_ID,
        trigger="manual",
        session_factory=store,
    )
    assert repeated.outcome == "existing_transcript"
    assert store.transcripts == [existing]


@pytest.mark.asyncio
async def test_initial_collector_grace_is_durable_and_blocks_first_attempt(
    monkeypatch,
):
    meeting = completed_meeting()
    store = MemoryDatabase(meeting)
    prepare = AsyncMock()
    monkeypatch.setattr(deferred, "INITIAL_GRACE_SECONDS", 60.0)
    monkeypatch.setattr(deferred, "_prepare_batch", prepare)

    result = await deferred.request_deferred_transcription(
        TEST_MEETING_ID,
        trigger="post_meeting",
        session_factory=store,
    )

    state = meeting.data[deferred.STATE_KEY]
    enqueued_at = datetime.fromisoformat(state["enqueued_at"])
    grace_until = datetime.fromisoformat(state["collector_grace_until"])
    assert result.status == deferred.STATUS_PENDING
    assert result.outcome == "not_due"
    assert state["next_attempt_at"] == state["collector_grace_until"]
    assert (grace_until - enqueued_at).total_seconds() == 60.0
    assert state["attempts"] == 0
    prepare.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("spool", "with_recording", "expected_code"),
    [
        (PendingSpool(), True, "recording_spooling"),
        (NoPendingSpool(), False, "completed_recording_missing"),
    ],
)
async def test_missing_or_spooling_recording_is_retryable(
    monkeypatch, spool, with_recording, expected_code
):
    meeting = completed_meeting(with_recording=with_recording)
    store = MemoryDatabase(meeting)
    monkeypatch.setattr(deferred, "get_recording_spool", lambda: spool)
    finalizer = AsyncMock(side_effect=no_op_finalizer)

    result = await deferred.request_deferred_transcription(
        TEST_MEETING_ID,
        trigger="post_meeting",
        session_factory=store,
        finalize_master=finalizer,
    )

    assert result.status == "retryable"
    assert meeting.data[deferred.STATE_KEY]["last_error_code"] == expected_code
    assert meeting.data[deferred.STATE_KEY]["next_attempt_at"]
    if expected_code == "recording_spooling":
        finalizer.assert_not_awaited()


@pytest.mark.asyncio
async def test_transient_asr_retry_survives_fresh_service_invocation(monkeypatch):
    meeting = completed_meeting()
    store = MemoryDatabase(meeting)
    storage = ReadOnlyStorage(b"RIFF\x00\x00\x00\x00WAVE")
    monkeypatch.setattr(deferred, "get_recording_spool", lambda: NoPendingSpool())
    monkeypatch.setattr(deferred, "RETRY_BASE_SECONDS", 0.0)

    first = await deferred.request_deferred_transcription(
        TEST_MEETING_ID,
        trigger="post_meeting",
        session_factory=store,
        storage_factory=lambda _backend: storage,
        client_factory=response_factory(503, {"error": "not persisted"}),
        finalize_master=no_op_finalizer,
    )
    assert first.status == "retryable"
    assert first.attempts == 1
    assert store.transcripts == []

    second = await deferred.request_deferred_transcription(
        TEST_MEETING_ID,
        trigger="sweep",
        session_factory=store,
        storage_factory=lambda _backend: storage,
        client_factory=response_factory(200, asr_payload()),
        finalize_master=no_op_finalizer,
    )
    assert second.status == "succeeded"
    assert second.attempts == 2
    assert len(store.transcripts) == 2


@pytest.mark.asyncio
async def test_non_retryable_asr_4xx_is_permanent(monkeypatch):
    meeting = completed_meeting()
    store = MemoryDatabase(meeting)
    storage = ReadOnlyStorage(b"RIFF\x00\x00\x00\x00WAVE")
    monkeypatch.setattr(deferred, "get_recording_spool", lambda: NoPendingSpool())

    result = await deferred.request_deferred_transcription(
        TEST_MEETING_ID,
        trigger="manual",
        session_factory=store,
        storage_factory=lambda _backend: storage,
        client_factory=response_factory(400, {"error": "not persisted"}),
        finalize_master=no_op_finalizer,
    )

    assert result.status == "permanent"
    assert result.detail_code == "asr_http_400"
    assert meeting.data[deferred.STATE_KEY]["next_attempt_at"] is None
    assert store.transcripts == []


@pytest.mark.asyncio
async def test_http_200_zero_segments_is_retryable_failure(monkeypatch):
    meeting = completed_meeting()
    store = MemoryDatabase(meeting)
    storage = ReadOnlyStorage(b"RIFF\x00\x00\x00\x00WAVE")
    monkeypatch.setattr(deferred, "get_recording_spool", lambda: NoPendingSpool())

    result = await deferred.request_deferred_transcription(
        TEST_MEETING_ID,
        trigger="post_meeting",
        session_factory=store,
        storage_factory=lambda _backend: storage,
        client_factory=response_factory(200, {"language": "en", "segments": []}),
        finalize_master=no_op_finalizer,
    )

    assert result.status == "retryable"
    assert result.detail_code == "asr_zero_segments"
    assert store.transcripts == []
    assert meeting.data[deferred.STATE_KEY]["status"] != "succeeded"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "client_factory",
    [
        raw_response_factory(200, b"not-json"),
        response_factory(200, {"language": "en", "segments": "malformed"}),
    ],
)
async def test_malformed_http_200_asr_response_uses_bounded_retry(
    monkeypatch, client_factory
):
    meeting = completed_meeting()
    store = MemoryDatabase(meeting)
    storage = ReadOnlyStorage(b"RIFF\x00\x00\x00\x00WAVE")
    monkeypatch.setattr(deferred, "get_recording_spool", lambda: NoPendingSpool())

    result = await deferred.request_deferred_transcription(
        TEST_MEETING_ID,
        trigger="post_meeting",
        session_factory=store,
        storage_factory=lambda _backend: storage,
        client_factory=client_factory,
        finalize_master=no_op_finalizer,
    )

    assert result.status == deferred.STATUS_RETRYABLE
    assert result.detail_code == "invalid_asr_response"
    assert result.next_attempt_at
    assert store.transcripts == []


def prepared_batch() -> deferred.PreparedBatch:
    payload = asr_payload()
    return deferred._prepare_segments(
        TEST_MEETING_ID,
        payload,
        requested_language=None,
        session_uid=TEST_SESSION_UID,
        speaker_events=[],
        recording_storage_path="recordings/5/1/sess/audio/master.wav",
    )


@pytest.mark.asyncio
async def test_atomic_batch_rollback_then_duplicate_retry_is_idempotent():
    token = "claim-token"
    meeting = completed_meeting()
    meeting.data[deferred.STATE_KEY] = {
        "version": 1,
        "source": deferred.SOURCE_MARKER,
        "status": "running",
        "outcome": "running",
        "attempts": 1,
        "claim_token": token,
    }
    store = MemoryDatabase(meeting)
    claim = deferred.DeferredClaim(TEST_MEETING_ID, token, 1, None)
    batch = prepared_batch()

    store.fail_next_commit = True
    with pytest.raises(RuntimeError, match="simulated commit interruption"):
        await deferred._persist_success(claim, batch, session_factory=store)
    assert store.transcripts == []
    assert meeting.data[deferred.STATE_KEY]["status"] == "running"

    success = await deferred._persist_success(claim, batch, session_factory=store)
    duplicate = await deferred._persist_success(claim, batch, session_factory=store)

    assert success.status == "succeeded"
    assert duplicate.outcome == "already_succeeded"
    assert len(store.transcripts) == len(batch.segments)
    assert len({item.segment_id for item in store.transcripts}) == len(batch.segments)


@pytest.mark.asyncio
async def test_late_live_commit_wins_before_deferred_atomic_persistence():
    token = "claim-token"
    meeting = completed_meeting()
    meeting.data[deferred.STATE_KEY] = {
        "version": 1,
        "source": deferred.SOURCE_MARKER,
        "status": deferred.STATUS_RUNNING,
        "outcome": deferred.STATUS_RUNNING,
        "attempts": 1,
        "claim_token": token,
    }
    live = Transcription(
        meeting_id=TEST_MEETING_ID,
        start_time=0,
        end_time=1,
        text="live row",
        segment_id="live:race-winner",
    )
    store = MemoryDatabase(meeting, transcripts=[live])
    claim = deferred.DeferredClaim(TEST_MEETING_ID, token, 1, None)

    result = await deferred._persist_success(
        claim, prepared_batch(), session_factory=store
    )

    assert result.status == "skipped"
    assert result.outcome == "existing_transcript"
    assert store.transcripts == [live]
    state = meeting.data[deferred.STATE_KEY]
    assert state["status"] == deferred.STATUS_SUCCEEDED
    assert state["outcome"] == "skipped_existing_transcript"
    assert "transcription_source" not in meeting.data


def test_segment_ids_are_deterministic_and_batch_validation_is_all_or_nothing():
    first = prepared_batch()
    second = prepared_batch()
    assert [item.segment_id for item in first.segments] == [
        item.segment_id for item in second.segments
    ]

    invalid = asr_payload()
    invalid["segments"][1]["end"] = invalid["segments"][1]["start"]
    with pytest.raises(deferred.DeferredTranscriptionError) as exc:
        deferred._prepare_segments(
            TEST_MEETING_ID,
            invalid,
            requested_language=None,
            session_uid=TEST_SESSION_UID,
            speaker_events=[],
            recording_storage_path="recordings/5/1/sess/audio/master.wav",
        )
    assert exc.value.code == "invalid_asr_segment"
    assert exc.value.retryable is True


@pytest.mark.asyncio
async def test_concurrent_claims_have_exactly_one_lease_owner():
    meeting = completed_meeting()
    store = MemoryDatabase(meeting)
    await deferred._ensure_pending(
        TEST_MEETING_ID,
        trigger="post_meeting",
        requested_language=None,
        expected_user_id=None,
        session_factory=store,
    )

    results = await asyncio.gather(
        deferred._claim_pending(
            TEST_MEETING_ID, trigger="post_meeting", session_factory=store
        ),
        deferred._claim_pending(
            TEST_MEETING_ID, trigger="sweep", session_factory=store
        ),
    )

    claims = [item for item in results if isinstance(item, deferred.DeferredClaim)]
    rejected = [
        item
        for item in results
        if isinstance(item, deferred.DeferredTranscriptionResult)
    ]
    assert len(claims) == 1
    assert len(rejected) == 1
    assert rejected[0].outcome == "already_running"
    assert meeting.data[deferred.STATE_KEY]["claim_token"] == claims[0].token


@pytest.mark.asyncio
async def test_manual_endpoint_reuses_shared_service(client):
    shared_result = deferred.DeferredTranscriptionResult(
        meeting_id=TEST_MEETING_ID,
        status="succeeded",
        outcome="succeeded",
        segment_count=2,
        attempts=1,
    )
    with patch(
        "meeting_api.meetings.request_deferred_transcription",
        new_callable=AsyncMock,
        return_value=shared_result,
    ) as shared:
        response = await client.post(
            f"/meetings/{TEST_MEETING_ID}/transcribe",
            json={"language": "en"},
        )

    assert response.status_code == 200
    assert response.json()["segment_count"] == 2
    shared.assert_awaited_once_with(
        TEST_MEETING_ID,
        trigger="manual",
        requested_language="en",
        expected_user_id=TEST_USER_ID,
    )


@pytest.mark.asyncio
async def test_manual_endpoint_returns_202_for_durable_retry(client):
    shared_result = deferred.DeferredTranscriptionResult(
        meeting_id=TEST_MEETING_ID,
        status="retryable",
        outcome="asr_http_503",
        attempts=1,
        next_attempt_at=datetime.now(timezone.utc).isoformat(),
        detail_code="asr_http_503",
    )
    with patch(
        "meeting_api.meetings.request_deferred_transcription",
        new_callable=AsyncMock,
        return_value=shared_result,
    ):
        response = await client.post(f"/meetings/{TEST_MEETING_ID}/transcribe")

    assert response.status_code == 202
    assert response.headers["Retry-After"] == "1"
    assert response.json()["status"] == "retryable"


@pytest.mark.asyncio
async def test_repeated_manual_existing_transcript_remains_conflict(client):
    repeated_result = deferred.DeferredTranscriptionResult(
        meeting_id=TEST_MEETING_ID,
        status="succeeded",
        outcome="existing_transcript",
        segment_count=0,
        attempts=0,
    )
    with patch(
        "meeting_api.meetings.request_deferred_transcription",
        new_callable=AsyncMock,
        return_value=repeated_result,
    ):
        first = await client.post(f"/meetings/{TEST_MEETING_ID}/transcribe")
        second = await client.post(f"/meetings/{TEST_MEETING_ID}/transcribe")

    assert first.status_code == 409
    assert second.status_code == 409


@pytest.mark.asyncio
async def test_post_meeting_wiring_runs_recovery_after_recording_finalization(
    monkeypatch,
):
    from meeting_api import post_meeting

    events: list[str] = []
    meeting = completed_meeting()

    class Session:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return None

        async def get(self, *_args):
            return meeting

        async def commit(self):
            return None

    async def finalize(*_args):
        events.append("finalize")
        return 1

    async def recover(*_args, **_kwargs):
        events.append("recover")
        return deferred.DeferredTranscriptionResult(
            TEST_MEETING_ID, "succeeded", "succeeded", segment_count=2
        )

    monkeypatch.setattr(post_meeting, "async_session_local", Session)
    monkeypatch.setattr(post_meeting, "finalize_in_progress_recordings", finalize)
    monkeypatch.setattr(deferred, "request_deferred_transcription", recover)
    monkeypatch.setattr(
        post_meeting, "aggregate_transcription", AsyncMock(return_value=True)
    )
    monkeypatch.setattr(post_meeting, "send_completion_webhook", AsyncMock())
    monkeypatch.setattr(post_meeting, "fire_post_meeting_hooks", AsyncMock())

    await post_meeting.run_all_tasks(TEST_MEETING_ID)

    assert events == ["finalize", "recover"]


@pytest.mark.asyncio
async def test_sweep_discovers_only_durably_marked_no_state_meetings():
    captured: dict[str, Any] = {}

    class SweepSession:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return None

        async def execute(self, statement, params):
            captured["sql"] = str(statement)
            captured["params"] = params
            return Result(rows=[(TEST_MEETING_ID,)])

    candidates = await deferred.list_sweep_candidates(
        session_factory=SweepSession,
        batch_size=3,
    )

    assert candidates == [TEST_MEETING_ID]
    assert "deferred_transcription_recovery_enabled" in captured["sql"]
    assert "NOT (data ? 'deferred_transcription')" in captured["sql"]
    assert captured["params"]["batch_size"] == 3


@pytest.mark.asyncio
async def test_health_surface_exposes_pending_overdue_exhausted_and_last_run(client):
    payload = {
        "status": "degraded",
        "pending": 3,
        "overdue": 2,
        "exhausted": 1,
        "permanent": 1,
        "last_run_at": "2026-07-16T00:00:00+00:00",
        "last_run_result": {"examined": 4, "retryable": 2},
        "max_attempts": 8,
        "sweep_batch_size": 10,
    }
    with patch(
        "meeting_api.deferred_transcription.deferred_transcription_health",
        new_callable=AsyncMock,
        return_value=payload,
    ):
        response = await client.get("/health/deferred-transcription")

    assert response.status_code == 503
    assert response.json() == payload
