"""Synthetic safety tests for the Teams caption recovery utility."""

from __future__ import annotations

import asyncio
import hashlib
import importlib.util
import json
import stat
import sys
from contextlib import AbstractAsyncContextManager
from pathlib import Path
from types import ModuleType
from typing import Any, Mapping, Sequence

import pytest


SCRIPT_PATH = (
    Path(__file__).resolve().parents[1] / "scripts" / "teams_caption_recovery.py"
)


def _load_module() -> ModuleType:
    spec = importlib.util.spec_from_file_location(
        "teams_caption_recovery_for_tests", SCRIPT_PATH
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


recovery = _load_module()

SESSION_ALPHA = "11111111-1111-4111-8111-111111111111"
SESSION_BETA = "22222222-2222-4222-8222-222222222222"


def _timestamp(milliseconds: int) -> str:
    seconds, millis = divmod(milliseconds, 1000)
    return f"2026-01-01T00:00:{seconds:02d}.{millis:03d}Z"


def _caption_log(
    *,
    meeting_id: int,
    session_uid: str,
    milliseconds: int,
    speaker: str,
    text: str,
) -> str:
    return json.dumps(
        {
            "ts": _timestamp(milliseconds),
            "level": "info",
            "meeting_id": meeting_id,
            "session_uid": session_uid,
            "platform": "teams",
            "subsystem": recovery.CAPTION_SUBSYSTEM,
            "msg": f'"{speaker}": {text}',
        },
        sort_keys=True,
        separators=(",", ":"),
    )


def _meeting_row(
    *,
    meeting_id: int,
    session_uid: str,
    events: Sequence[tuple[int, str, str]],
    platform: str = "teams",
    truncated: bool = False,
) -> dict[str, Any]:
    logs = [
        _caption_log(
            meeting_id=meeting_id,
            session_uid=session_uid,
            milliseconds=milliseconds,
            speaker=speaker,
            text=text,
        )
        for milliseconds, speaker, text in events
    ]
    return {
        "meeting_id": meeting_id,
        "user_id": 1,
        "platform": platform,
        "platform_specific_id": f"synthetic-{meeting_id}",
        "status": "completed",
        "start_time": "2025-12-31T23:59:55.000000",
        "end_time": "2026-01-01T00:01:00.000000",
        "created_at": "2025-12-31T23:59:50.000000",
        "updated_at": "2026-01-01T00:01:01.000000",
        "data": {
            "bot_logs": logs,
            "bot_logs_truncated": truncated,
            "synthetic_private_marker": "must-never-be-emitted",
        },
    }


def _session_row(*, meeting_id: int, session_uid: str, row_id: int) -> dict[str, Any]:
    return {
        "id": row_id,
        "meeting_id": meeting_id,
        "session_uid": session_uid,
        "session_start_time": "2026-01-01T00:00:00.000+00:00",
    }


def _write_private(path: Path, content: str) -> None:
    path.write_text(content, encoding="utf-8")
    path.chmod(0o600)


def _write_archive(
    root: Path,
    *,
    meetings: Sequence[Mapping[str, Any]],
    sessions: Sequence[Mapping[str, Any]],
    minio_objects: Sequence[Mapping[str, Any]] = (),
    pel_entries: Sequence[Mapping[str, Any]] = (),
) -> Path:
    root.mkdir(mode=0o700, parents=True)
    root.chmod(0o700)
    artifacts = {
        "meetings-synthetic.jsonl": "\n".join(
            json.dumps(row, sort_keys=True) for row in meetings
        )
        + "\n",
        "sessions-synthetic.jsonl": "\n".join(
            json.dumps(row, sort_keys=True) for row in sessions
        )
        + "\n",
        "minio-recordings-manifest.json": json.dumps(
            {
                "bucket": "synthetic",
                "object_count": len(minio_objects),
                "objects": list(minio_objects),
            },
            sort_keys=True,
        ),
        "redis-collector-pel.json": json.dumps(
            {
                "entries": list(pel_entries),
                "group": "synthetic-group",
                "pending_count": len(pel_entries),
                "stream": "synthetic-stream",
            },
            sort_keys=True,
        ),
    }
    for name, content in artifacts.items():
        _write_private(root / name, content)
    manifest_lines = []
    for name in sorted(artifacts):
        digest = hashlib.sha256((root / name).read_bytes()).hexdigest()
        manifest_lines.append(f"{digest}  {name}")
    _write_private(root / "SHA256SUMS", "\n".join(manifest_lines) + "\n")
    return root


def _one_meeting_archive(
    tmp_path: Path,
    events: Sequence[tuple[int, str, str]],
    *,
    meeting_id: int = 101,
    truncated: bool = False,
    platform: str = "teams",
) -> Path:
    return _write_archive(
        tmp_path / "archive",
        meetings=[
            _meeting_row(
                meeting_id=meeting_id,
                session_uid=SESSION_ALPHA,
                events=events,
                truncated=truncated,
                platform=platform,
            )
        ],
        sessions=[
            _session_row(
                meeting_id=meeting_id,
                session_uid=SESSION_ALPHA,
                row_id=501,
            )
        ],
    )


def _existing(candidate: Any, **changes: Any) -> Any:
    values = {
        "meeting_id": candidate.meeting_id,
        "start_time": candidate.start_time,
        "end_time": candidate.end_time,
        "text": candidate.text,
        "speaker": candidate.speaker,
        "language": candidate.language,
        "session_uid": candidate.session_uid,
        "segment_id": candidate.segment_id,
    }
    values.update(changes)
    return recovery.ExistingTranscript(**values)


def _live_meeting_row(meeting_plan: Any) -> dict[str, Any]:
    meeting = meeting_plan.meeting
    return {
        "meeting_id": meeting.meeting_id,
        "user_id": meeting.user_id,
        "platform": meeting.platform,
        "platform_specific_id": meeting.platform_specific_id,
        "status": meeting.status,
        "start_time": meeting.start_time.replace(tzinfo=None),
        "end_time": meeting.end_time.replace(tzinfo=None),
        "created_at": meeting.created_at.replace(tzinfo=None),
        "updated_at": meeting.updated_at.replace(tzinfo=None),
        "data_json": json.dumps(meeting.data, sort_keys=True),
    }


def _live_session_row(meeting_plan: Any) -> dict[str, Any]:
    session = meeting_plan.session
    return {
        "id": session.row_id,
        "meeting_id": session.meeting_id,
        "session_uid": session.session_uid,
        "session_start_time": session.session_start_time,
    }


def test_incremental_dedupe_retains_final_revision_branch(tmp_path: Path) -> None:
    archive = _one_meeting_archive(
        tmp_path,
        [
            (1000, "Speaker One", "alpha"),
            (1100, "Speaker One", "alpha"),
            (1200, "Speaker One", "alpha beta"),
            (1300, "Speaker One", "alpha"),
            (1400, "Speaker One", "alpha revised"),
            (2000, "Speaker One", "separate utterance"),
        ],
    )
    plan = recovery.build_recovery_plan(archive, [101])
    assert len(plan.candidates) == 2
    assert plan.candidates[0].text == "alpha revised"
    assert plan.candidates[1].text == "separate utterance"
    assert plan.candidates[0].end_time == plan.candidates[1].start_time


def test_speaker_and_nonprefix_text_create_boundaries(tmp_path: Path) -> None:
    archive = _one_meeting_archive(
        tmp_path,
        [
            (1000, "Speaker One", "first"),
            (1200, "Speaker One", "first grows"),
            (1500, "Speaker Two", "second"),
            (1700, "Speaker Two", "second grows"),
            (2200, "Speaker Two", "third"),
        ],
    )
    plan = recovery.build_recovery_plan(archive, [101])
    assert len(plan.candidates) == 3
    assert [candidate.speaker for candidate in plan.candidates] == [
        "Speaker One",
        "Speaker Two",
        "Speaker Two",
    ]


def test_unseen_prefix_shrink_is_rejected_as_ambiguous(tmp_path: Path) -> None:
    archive = _one_meeting_archive(
        tmp_path,
        [
            (1000, "Speaker One", "alpha beta"),
            (1200, "Speaker One", "alpha"),
        ],
    )
    with pytest.raises(recovery.RecoveryRefusal) as refusal:
        recovery.build_recovery_plan(archive, [101])
    assert refusal.value.code == "caption_shrink_ambiguous"


def test_truncated_caption_is_partial_and_not_completed(tmp_path: Path) -> None:
    capped = "x" * 80 + "..."
    archive = _one_meeting_archive(
        tmp_path,
        [
            (1000, "Speaker One", capped),
            (1200, "Speaker One", capped),
            (2000, "Speaker Two", "next"),
        ],
        truncated=True,
    )
    plan = recovery.build_recovery_plan(archive, [101])
    first = plan.candidates[0]
    assert first.text == "x" * 80
    assert first.logger_truncated is True
    summary = recovery.safe_plan_summary(plan)
    meeting = summary["meetings"][0]
    assert meeting["caption_text_truncated"] == "PRESENT"
    assert meeting["archive_head_truncated"] == "PRESENT"
    assert meeting["transcript_completeness"] == "INCOMPLETE_TAIL_ONLY"
    assert meeting["archived_recording_object"] == "ABSENT"
    assert meeting["candidates"][0]["status"] == "NOT_CHECKED"


def test_deterministic_ids_change_only_with_provenance(tmp_path: Path) -> None:
    archive_one = _one_meeting_archive(
        tmp_path / "one", [(1000, "Speaker One", "alpha")]
    )
    archive_two = _one_meeting_archive(
        tmp_path / "two", [(1000, "Speaker One", "beta")]
    )
    first = recovery.build_recovery_plan(archive_one, [101])
    repeated = recovery.build_recovery_plan(archive_one, [101])
    changed = recovery.build_recovery_plan(archive_two, [101])
    assert first.candidates[0].segment_id == repeated.candidates[0].segment_id
    assert first.candidates[0].segment_id != changed.candidates[0].segment_id
    assert first.candidates[0].segment_id.startswith("backfill:teams-caption:v1:101:")
    assert first.candidates[0].end_time - first.candidates[
        0
    ].start_time == pytest.approx(0.01)


def test_idempotent_insert_planning_and_conflict(tmp_path: Path) -> None:
    archive = _one_meeting_archive(tmp_path, [(1000, "Speaker One", "alpha")])
    plan = recovery.build_recovery_plan(archive, [101])
    candidate = plan.candidates[0]
    first = recovery.plan_transcript_inserts(plan, [])
    assert first.missing == (candidate,)
    assert first.present == ()
    repeated = recovery.plan_transcript_inserts(plan, [_existing(candidate)])
    assert repeated.missing == ()
    assert repeated.present == (candidate,)
    with pytest.raises(recovery.RecoveryRefusal) as conflict:
        recovery.plan_transcript_inserts(
            plan, [_existing(candidate, text="different synthetic value")]
        )
    assert conflict.value.code == "conflicting_backfill_row"


def test_existing_non_backfill_row_is_refused(tmp_path: Path) -> None:
    archive = _one_meeting_archive(tmp_path, [(1000, "Speaker One", "alpha")])
    plan = recovery.build_recovery_plan(archive, [101])
    row = _existing(plan.candidates[0], segment_id="live-segment")
    with pytest.raises(recovery.RecoveryRefusal) as refusal:
        recovery.plan_transcript_inserts(plan, [row])
    assert refusal.value.code == "existing_non_backfill_transcript"


def test_live_identity_mismatch_is_refused(tmp_path: Path) -> None:
    archive = _one_meeting_archive(tmp_path, [(1000, "Speaker One", "alpha")])
    plan = recovery.build_recovery_plan(archive, [101])
    meeting_plan = plan.meetings[0]
    meeting_row = _live_meeting_row(meeting_plan)
    session_row = _live_session_row(meeting_plan)
    recovery.validate_live_identity(plan, [meeting_row], [session_row], [])
    meeting_row["platform_specific_id"] = "different-identity"
    with pytest.raises(recovery.RecoveryRefusal) as refusal:
        recovery.validate_live_identity(plan, [meeting_row], [session_row], [])
    assert refusal.value.code == "live_meeting_identity_mismatch"


def test_safe_output_redacts_text_speaker_and_private_marker(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    private_speaker = "Synthetic Private Speaker"
    private_text = "synthetic caption that must stay private"
    archive = _one_meeting_archive(tmp_path, [(1000, private_speaker, private_text)])
    exit_code = recovery.main(
        ["--archive", str(archive), "--expected-meeting-id", "101"]
    )
    captured = capsys.readouterr()
    assert exit_code == 0
    assert private_speaker not in captured.out
    assert private_text not in captured.out
    assert "must-never-be-emitted" not in captured.out
    assert captured.err == ""


def test_manifest_mismatch_refuses_before_parsing(tmp_path: Path) -> None:
    archive = _one_meeting_archive(tmp_path, [(1000, "Speaker One", "alpha")])
    meeting_file = archive / "meetings-synthetic.jsonl"
    meeting_file.write_text("not parsed", encoding="utf-8")
    meeting_file.chmod(0o600)
    with pytest.raises(recovery.RecoveryRefusal) as refusal:
        recovery.build_recovery_plan(archive, [101])
    assert refusal.value.code == "manifest_mismatch"


def test_apply_without_confirmation_is_refused(tmp_path: Path) -> None:
    archive = _one_meeting_archive(tmp_path, [(1000, "Speaker One", "alpha")])
    plan = recovery.build_recovery_plan(archive, [101])
    with pytest.raises(recovery.RecoveryRefusal) as refusal:
        recovery.validate_apply_confirmation(
            plan, confirmation=None, result_path=tmp_path / "result.json"
        )
    assert refusal.value.code == "apply_confirmation_required"
    with pytest.raises(recovery.RecoveryRefusal) as mismatch:
        recovery.validate_apply_confirmation(
            plan,
            confirmation="0" * 64,
            result_path=tmp_path / "result.json",
        )
    assert mismatch.value.code == "apply_confirmation_mismatch"


def test_private_result_is_atomic_0600_and_cannot_touch_archive(
    tmp_path: Path,
) -> None:
    archive = _one_meeting_archive(tmp_path, [(1000, "Speaker One", "alpha")])
    result = tmp_path / "private-result.json"
    recovery.preflight_private_result_path(result, archive_root=archive)
    recovery.write_private_result_atomic(
        result, {"status": "PRESENT"}, archive_root=archive
    )
    assert stat.S_IMODE(result.stat().st_mode) == 0o600
    assert json.loads(result.read_text()) == {"status": "PRESENT"}
    with pytest.raises(recovery.RecoveryRefusal) as refusal:
        recovery.write_private_result_atomic(
            archive / "forbidden.json",
            {"status": "PRESENT"},
            archive_root=archive,
        )
    assert refusal.value.code == "result_path_inside_source_archive"


def test_target_session_recording_object_is_refused(tmp_path: Path) -> None:
    archive = _write_archive(
        tmp_path / "archive",
        meetings=[
            _meeting_row(
                meeting_id=101,
                session_uid=SESSION_ALPHA,
                events=[(1000, "Speaker One", "alpha")],
            )
        ],
        sessions=[_session_row(meeting_id=101, session_uid=SESSION_ALPHA, row_id=501)],
        minio_objects=[
            {
                "etag": "synthetic",
                "key": f"recordings/1/900/{SESSION_ALPHA}/audio/000000.webm",
                "last_modified": "synthetic",
                "size": 1,
            }
        ],
    )
    with pytest.raises(recovery.RecoveryRefusal) as refusal:
        recovery.build_recovery_plan(archive, [101])
    assert refusal.value.code == "recording_object_present"


def test_non_teams_unexpected_id_and_missing_session_are_refused(
    tmp_path: Path,
) -> None:
    non_teams = _one_meeting_archive(
        tmp_path / "non-teams",
        [(1000, "Speaker One", "alpha")],
        platform="other-platform",
    )
    with pytest.raises(recovery.RecoveryRefusal) as platform_refusal:
        recovery.build_recovery_plan(non_teams, [101])
    assert platform_refusal.value.code == "non_teams_meeting"

    unexpected = _one_meeting_archive(
        tmp_path / "unexpected", [(1000, "Speaker One", "alpha")]
    )
    with pytest.raises(recovery.RecoveryRefusal) as id_refusal:
        recovery.build_recovery_plan(unexpected, [202])
    assert id_refusal.value.code == "unexpected_meeting_ids"

    missing_session_root = tmp_path / "missing-session" / "archive"
    missing_session = _write_archive(
        missing_session_root,
        meetings=[
            _meeting_row(
                meeting_id=101,
                session_uid=SESSION_ALPHA,
                events=[(1000, "Speaker One", "alpha")],
            )
        ],
        sessions=[_session_row(meeting_id=202, session_uid=SESSION_BETA, row_id=502)],
    )
    with pytest.raises(recovery.RecoveryRefusal) as session_refusal:
        recovery.build_recovery_plan(missing_session, [101])
    assert session_refusal.value.code == "missing_or_ambiguous_session_identity"


class _Transaction(AbstractAsyncContextManager[None]):
    def __init__(self, owner: Any) -> None:
        self.owner = owner

    async def __aenter__(self) -> None:
        self.owner.transactions += 1
        return None

    async def __aexit__(self, *args: Any) -> None:
        return None


class _FakeApplyConnection:
    def __init__(self, plan: Any, *, existing: bool = False) -> None:
        self.plan = plan
        self.transactions = 0
        self.insert_calls: list[tuple[str, tuple[Any, ...]]] = []
        self.transcripts = (
            [self._row(candidate) for candidate in plan.candidates] if existing else []
        )

    @staticmethod
    def _row(candidate: Any) -> dict[str, Any]:
        return {
            "meeting_id": candidate.meeting_id,
            "start_time": candidate.start_time,
            "end_time": candidate.end_time,
            "text": candidate.text,
            "speaker": candidate.speaker,
            "language": candidate.language,
            "session_uid": candidate.session_uid,
            "segment_id": candidate.segment_id,
        }

    def transaction(self, **_kwargs: Any) -> _Transaction:
        return _Transaction(self)

    async def fetch(self, query: str, _ids: Sequence[int]) -> list[dict[str, Any]]:
        meeting_plan = self.plan.meetings[0]
        if "FROM meeting_sessions" in query:
            return [_live_session_row(meeting_plan)]
        if "FROM meetings" in query:
            return [_live_meeting_row(meeting_plan)]
        if "FROM recordings" in query:
            return []
        if "FROM transcriptions" in query:
            return list(self.transcripts)
        raise AssertionError("unexpected SQL surface")

    async def fetchrow(self, query: str, *args: Any) -> dict[str, Any]:
        self.insert_calls.append((query, args))
        candidate = next(
            item for item in self.plan.candidates if item.segment_id == args[7]
        )
        self.transcripts.append(self._row(candidate))
        return {"meeting_id": candidate.meeting_id, "segment_id": candidate.segment_id}


def test_apply_uses_one_transaction_and_exact_rerun_is_idempotent(
    tmp_path: Path,
) -> None:
    archive = _one_meeting_archive(tmp_path, [(1000, "Speaker One", "alpha")])
    plan = recovery.build_recovery_plan(archive, [101])
    first_connection = _FakeApplyConnection(plan)
    inserted, present = asyncio.run(
        recovery.apply_with_connection(first_connection, plan)
    )
    assert (inserted, present) == (1, 0)
    assert first_connection.transactions == 1
    assert len(first_connection.insert_calls) == 1
    query, arguments = first_connection.insert_calls[0]
    assert "$1" in query and "$8" in query
    assert plan.candidates[0].text not in query
    assert arguments[7] == plan.candidates[0].segment_id

    rerun_connection = _FakeApplyConnection(plan, existing=True)
    inserted, present = asyncio.run(
        recovery.apply_with_connection(rerun_connection, plan)
    )
    assert (inserted, present) == (0, 1)
    assert rerun_connection.transactions == 1
    assert rerun_connection.insert_calls == []


def _pel_entry(*, meeting_id: int, session_uid: str, message_id: str) -> dict[str, Any]:
    segment = {
        "start": 1.0,
        "end": 2.0,
        "text": "synthetic pel text",
        "speaker": "Synthetic PEL Speaker",
        "language": "en",
        "completed": True,
        "segment_id": "synthetic-pel-segment",
    }
    payload = {
        "meeting_id": str(meeting_id),
        "platform": "teams",
        "segments": [segment],
        "token": "synthetic-noncredential-material",
        "type": "transcription",
        "uid": session_uid,
    }
    return {
        "pending": {
            "consumer": "synthetic-consumer",
            "message_id": message_id,
            "time_since_delivered": 1,
            "times_delivered": 1,
        },
        "stream_entries": [
            [message_id, {"payload": json.dumps(payload, sort_keys=True)}]
        ],
    }


class _ReadOnlyRedis:
    def __init__(self, evidence: Any) -> None:
        self.evidence = evidence
        self.calls: list[str] = []

    async def xrange(self, **_kwargs: Any) -> list[Any]:
        self.calls.append("xrange")
        return [(self.evidence.message_id, self.evidence.stream_fields)]

    async def xpending_range(self, **_kwargs: Any) -> list[Any]:
        self.calls.append("xpending_range")
        return [{"message_id": self.evidence.message_id}]


class _ReadOnlyPostgres:
    def __init__(self, evidence: Any) -> None:
        self.evidence = evidence
        self.calls: list[str] = []

    async def fetch(self, query: str, *_args: Any) -> list[Any]:
        self.calls.append("fetch")
        assert query.lstrip().startswith("SELECT")
        return [dict(self.evidence.transcript_values)]


def test_pel_audit_calls_read_only_surfaces_and_reports_hashes_only(
    tmp_path: Path,
) -> None:
    message_id = "1000-0"
    archive_path = _write_archive(
        tmp_path / "archive",
        meetings=[
            _meeting_row(
                meeting_id=101,
                session_uid=SESSION_ALPHA,
                events=[(1000, "Speaker One", "alpha")],
            )
        ],
        sessions=[_session_row(meeting_id=101, session_uid=SESSION_ALPHA, row_id=501)],
        pel_entries=[
            _pel_entry(
                meeting_id=101,
                session_uid=SESSION_ALPHA,
                message_id=message_id,
            )
        ],
    )
    archive = recovery.verify_archive(archive_path)
    stream, group, evidence = recovery.load_pel_evidence(archive)
    redis_client = _ReadOnlyRedis(evidence[0])
    postgres = _ReadOnlyPostgres(evidence[0])
    result = asyncio.run(
        recovery.audit_pel_with_clients(
            stream=stream,
            group=group,
            evidence=evidence,
            redis_client=redis_client,
            postgres_connection=postgres,
        )
    )
    assert redis_client.calls == ["xrange", "xpending_range"]
    assert postgres.calls == ["fetch"]
    assert result["redis_stream"] == {"exact": 1, "absent": 0, "conflict": 0}
    assert result["redis_pel"] == {"present": 1, "absent": 0}
    assert result["postgres"] == {"exact": 1, "absent": 0, "conflict": 0}
    rendered = json.dumps(result, sort_keys=True)
    assert "synthetic pel text" not in rendered
    assert "Synthetic PEL Speaker" not in rendered
    assert "synthetic-noncredential-material" not in rendered
