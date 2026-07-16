#!/usr/bin/env python3
"""Deterministic regression tests for scripts/vexa-output-health.py."""

from __future__ import annotations

import contextlib
import dataclasses
import importlib.util
import io
import json
import sys
import types
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts/vexa-output-health.py"
SPEC = importlib.util.spec_from_file_location("vexa_output_health", SCRIPT)
assert SPEC and SPEC.loader
health = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = health
SPEC.loader.exec_module(health)


class FakeAsrProbe:
    def __init__(self, outcomes):
        self.outcomes = list(outcomes)
        self.calls = 0

    def check(self):
        self.calls += 1
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        if not outcome:
            raise health.AsrResponseError


class FakeRunner:
    """Small stateful fake for every subprocess boundary used by OutputHealth."""

    def __init__(self):
        self.states = {
            "worker-a": {"Status": "running", "Health": {"Status": "healthy"}},
            "worker-b": {"Status": "running", "Health": {"Status": "healthy"}},
            "lb": {"Status": "running"},
            "minio-c": {"Status": "running"},
            "meeting-c": {"Status": "running"},
        }
        self.network_attached = True
        self.aliases = ["minio-c", "minio"]
        self.recovery_calls = 0
        self.recovery_heals = True
        self.compose_calls = 0
        self.disconnect_calls = 0
        self.connect_calls = 0
        self.storage_calls = 0
        self.storage_always_fails = False
        self.collector_calls = 0
        self.collector_outcome = "ok"
        self.recovery_state_calls = 0
        self.recovery_state_outcome = "ok"
        self.inputs = []
        self.commands = []

    @staticmethod
    def _ok(stdout=""):
        return health.CommandResult(0, stdout, "")

    @staticmethod
    def _fail():
        return health.CommandResult(1, "", "fake failure")

    def run(self, args, *, input_text=None, timeout=None, cwd=None):
        del timeout, cwd
        args = list(args)
        self.commands.append(args)
        if input_text is not None:
            self.inputs.append(input_text)

        if len(args) >= 5 and args[1:3] == ["inspect", "--format"]:
            container = args[-1]
            if ".NetworkSettings.Networks" in args[3]:
                if container not in self.states:
                    return self._fail()
                networks = {}
                if self.network_attached:
                    networks["net"] = {
                        "Aliases": list(self.aliases),
                        "IPAMConfig": None,
                    }
                return self._ok(json.dumps(networks))
            state = self.states.get(container)
            return self._ok(json.dumps(state)) if state else self._fail()

        if len(args) >= 3 and args[1:3] == ["network", "disconnect"]:
            self.disconnect_calls += 1
            if not self.network_attached:
                return self._fail()
            self.network_attached = False
            self.aliases = []
            return self._ok()

        if len(args) >= 3 and args[1:3] == ["network", "connect"]:
            self.connect_calls += 1
            self.network_attached = True
            self.aliases = [
                args[index + 1] for index, arg in enumerate(args) if arg == "--alias"
            ]
            return self._ok()

        if len(args) >= 2 and args[1] == "compose":
            self.compose_calls += 1
            self.states["minio-c"] = {"Status": "running"}
            self.states["meeting-c"] = {"Status": "running"}
            return self._ok()

        if len(args) >= 3 and args[1:3] == ["exec", "-i"]:
            if input_text and "run_collector_canary_probe" in input_text:
                self.collector_calls += 1
                if self.collector_outcome == "boundary_failure":
                    raise health.CommandBoundaryError
                if self.collector_outcome == "timeout":
                    return health.CommandResult(
                        1,
                        "collector-canary-error:CollectorCanaryTimeout\n",
                        "",
                    )
                if self.collector_outcome == "malformed_ack":
                    return health.CommandResult(
                        1,
                        "collector-canary-error:CollectorCanaryAckMismatch\n",
                        "",
                    )
                if self.collector_outcome == "command_failure":
                    return self._fail()
                return self._ok("collector-canary-ok\n")

            if input_text and "recovery-health-ok" in input_text:
                self.recovery_state_calls += 1
                if self.recovery_state_outcome == "boundary_failure":
                    raise health.CommandBoundaryError
                if self.recovery_state_outcome == "backlog":
                    return health.CommandResult(
                        1,
                        "recovery-health-error:RuntimeError\n",
                        "",
                    )
                if self.recovery_state_outcome == "malformed":
                    return self._ok("unexpected-output\n")
                return self._ok("recovery-health-ok\n")

            self.storage_calls += 1
            topology_ok = (
                self.states.get("minio-c", {}).get("Status") == "running"
                and self.states.get("meeting-c", {}).get("Status") == "running"
                and self.network_attached
                and "minio" in self.aliases
            )
            if topology_ok and not self.storage_always_fails:
                return self._ok("storage-canary-ok\n")
            return self._fail()

        if args and args[-1].endswith("transcription-startup.py"):
            self.recovery_calls += 1
            if self.recovery_heals:
                self.states["worker-a"] = {
                    "Status": "running",
                    "Health": {"Status": "healthy"},
                }
                self.states["worker-b"] = {
                    "Status": "running",
                    "Health": {"Status": "healthy"},
                }
                self.states["lb"] = {"Status": "running"}
            return self._ok()

        raise AssertionError(f"unexpected command boundary: {args!r}")


def make_config():
    env = {
        "VEXA_OUTPUT_DOCKER_BIN": "docker",
        "VEXA_OUTPUT_PYTHON_BIN": "python3",
        "VEXA_OUTPUT_COMPOSE_ENV_FILE": "/tmp/vexa-test.env",
        "VEXA_OUTPUT_COMPOSE_PROJECT": "project",
        "VEXA_OUTPUT_NETWORK": "net",
        "VEXA_OUTPUT_MINIO_CONTAINER": "minio-c",
        "VEXA_OUTPUT_MEETING_API_CONTAINER": "meeting-c",
        "VEXA_OUTPUT_COLLECTOR_STREAM": "test-transcription-stream",
        "VEXA_OUTPUT_COLLECTOR_GROUP": "test-collector-group",
        "VEXA_OUTPUT_COLLECTOR_TIMEOUT_SECONDS": "7",
        "VEXA_OUTPUT_COLLECTOR_POLL_SECONDS": "0.2",
        "VEXA_OUTPUT_COLLECTOR_ACK_TTL_SECONDS": "45",
        "VEXA_OUTPUT_WORKER_1_CONTAINER": "worker-a",
        "VEXA_OUTPUT_WORKER_2_CONTAINER": "worker-b",
        "VEXA_OUTPUT_LB_CONTAINER": "lb",
        "VEXA_OUTPUT_WAIT_SECONDS": "0",
        "VEXA_OUTPUT_POLL_SECONDS": "0.1",
    }
    config = health.Config.from_env(env, ROOT)
    assert config.asr_expected_text == health.DEFAULT_ASR_EXPECTED_TEXT
    return config


class OutputHealthTests(unittest.TestCase):
    def run_health(self, runner, asr):
        command = health.OutputHealth(
            make_config(),
            runner,
            asr,
            sleep=lambda _seconds: None,
            monotonic=lambda: 0.0,
        )
        with contextlib.redirect_stdout(io.StringIO()):
            return command.run()

    def test_healthy_paths_are_probe_only_no_op(self):
        runner = FakeRunner()
        asr = FakeAsrProbe([True])

        self.assertEqual(self.run_health(runner, asr), 0)
        self.assertEqual(asr.calls, 1)
        self.assertEqual(runner.collector_calls, 1)
        self.assertEqual(runner.recovery_state_calls, 1)
        self.assertEqual(runner.storage_calls, 1)
        self.assertEqual(runner.recovery_calls, 0)
        self.assertEqual(runner.compose_calls, 0)
        self.assertEqual(runner.disconnect_calls, 0)
        self.assertEqual(runner.connect_calls, 0)

    def test_collector_timeout_is_hard_failure_without_repair(self):
        runner = FakeRunner()
        runner.collector_outcome = "timeout"

        self.assertEqual(self.run_health(runner, FakeAsrProbe([True])), 1)
        self.assertEqual(runner.collector_calls, 1)
        self.assertEqual(runner.recovery_calls, 0)
        self.assertEqual(runner.compose_calls, 0)
        self.assertEqual(runner.disconnect_calls, 0)
        self.assertEqual(runner.connect_calls, 0)

    def test_collector_malformed_ack_is_hard_failure(self):
        runner = FakeRunner()
        runner.collector_outcome = "malformed_ack"

        self.assertEqual(self.run_health(runner, FakeAsrProbe([True])), 1)
        self.assertEqual(runner.collector_calls, 1)

    def test_collector_container_command_failure_is_hard_failure(self):
        runner = FakeRunner()
        runner.collector_outcome = "command_failure"

        self.assertEqual(self.run_health(runner, FakeAsrProbe([True])), 1)
        self.assertEqual(runner.collector_calls, 1)

    def test_recovery_backlog_is_hard_failure_without_mutating_repair(self):
        runner = FakeRunner()
        runner.recovery_state_outcome = "backlog"

        self.assertEqual(self.run_health(runner, FakeAsrProbe([True])), 1)
        self.assertEqual(runner.recovery_state_calls, 1)
        self.assertEqual(runner.recovery_calls, 0)
        self.assertEqual(runner.compose_calls, 0)
        self.assertEqual(runner.disconnect_calls, 0)
        self.assertEqual(runner.connect_calls, 0)

    def test_recovery_probe_requires_exact_success_marker(self):
        runner = FakeRunner()
        runner.recovery_state_outcome = "malformed"

        self.assertEqual(self.run_health(runner, FakeAsrProbe([True])), 1)
        self.assertEqual(runner.recovery_state_calls, 1)

    def test_storage_starts_stopped_meeting_api_before_collector_probe(self):
        runner = FakeRunner()
        runner.states["meeting-c"] = {"Status": "exited"}

        self.assertEqual(self.run_health(runner, FakeAsrProbe([True])), 0)
        self.assertEqual(runner.compose_calls, 1)
        self.assertEqual(runner.collector_calls, 1)
        programs = [
            value
            for value in runner.inputs
            if "storage-canary" in value or "run_collector_canary_probe" in value
        ]
        self.assertIn("storage-canary", programs[0])
        self.assertIn("run_collector_canary_probe", programs[-1])

    def test_collector_probe_uses_safe_argv_and_stdin_boundary(self):
        config = dataclasses.replace(make_config(), asr_token="do-not-expose-secret")
        runner = FakeRunner()
        command = health.OutputHealth(
            config,
            runner,
            FakeAsrProbe([True]),
            sleep=lambda _seconds: None,
            monotonic=lambda: 0.0,
        )

        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(command.run(), 0)

        program = next(
            value for value in runner.inputs if "run_collector_canary_probe" in value
        )
        exec_command = next(
            args
            for args in runner.commands
            if args[1:3] == ["exec", "-i"] and args[-3:] == ["meeting-c", "python", "-"]
        )
        self.assertEqual(
            exec_command,
            ["docker", "exec", "-i", "meeting-c", "python", "-"],
        )
        self.assertIn('"stream":"test-transcription-stream"', program)
        self.assertIn('"group":"test-collector-group"', program)
        self.assertNotIn("do-not-expose-secret", program)
        self.assertNotIn("redis://", " ".join(exec_command))
        self.assertNotIn("token", " ".join(exec_command).casefold())
        compile(program, "<collector-canary>", "exec")

        recovery_program = next(
            value for value in runner.inputs if "recovery-health-ok" in value
        )
        self.assertIn(
            "http://127.0.0.1:8080/health/collector", recovery_program
        )
        self.assertIn("urlopen", recovery_program)
        self.assertNotIn("redis.asyncio", recovery_program)
        self.assertIn("deferred_transcription_health", recovery_program)
        self.assertIn("get_recording_spool", recovery_program)
        self.assertNotIn("do-not-expose-secret", recovery_program)
        compile(recovery_program, "<recovery-health>", "exec")

    def test_stopped_workers_trigger_one_recovery_and_canary_retry(self):
        runner = FakeRunner()
        runner.states["worker-a"] = {"Status": "exited"}
        runner.states["worker-b"] = {"Status": "exited"}
        asr = FakeAsrProbe([False, True])

        self.assertEqual(self.run_health(runner, asr), 0)
        self.assertEqual(runner.recovery_calls, 1)
        self.assertEqual(asr.calls, 2)

    def test_unrecovered_asr_fails_after_exactly_one_recovery(self):
        runner = FakeRunner()
        runner.states["worker-a"] = {"Status": "exited"}
        runner.states["worker-b"] = {"Status": "exited"}
        runner.recovery_heals = False
        asr = FakeAsrProbe([False, False])

        self.assertEqual(self.run_health(runner, asr), 1)
        self.assertEqual(runner.recovery_calls, 1)
        self.assertEqual(asr.calls, 2)

    def test_missing_minio_endpoint_is_connected_with_alias(self):
        runner = FakeRunner()
        runner.network_attached = False
        runner.aliases = []

        self.assertEqual(self.run_health(runner, FakeAsrProbe([True])), 0)
        self.assertEqual(runner.connect_calls, 1)
        self.assertEqual(runner.disconnect_calls, 0)
        self.assertIn("minio", runner.aliases)
        self.assertEqual(runner.storage_calls, 2)

    def test_attached_endpoint_missing_alias_is_reconnected(self):
        runner = FakeRunner()
        runner.aliases = ["minio-c"]

        self.assertEqual(self.run_health(runner, FakeAsrProbe([True])), 0)
        self.assertEqual(runner.disconnect_calls, 1)
        self.assertEqual(runner.connect_calls, 1)
        self.assertIn("minio", runner.aliases)

    def test_healthy_minio_endpoint_is_never_disconnected(self):
        runner = FakeRunner()

        self.assertEqual(self.run_health(runner, FakeAsrProbe([True])), 0)
        self.assertEqual(runner.disconnect_calls, 0)
        self.assertEqual(runner.connect_calls, 0)

    def test_stopped_minio_starts_only_scoped_compose_path(self):
        runner = FakeRunner()
        runner.states["minio-c"] = {"Status": "exited"}

        self.assertEqual(self.run_health(runner, FakeAsrProbe([True])), 0)
        self.assertEqual(runner.compose_calls, 1)
        self.assertEqual(runner.recovery_calls, 0)
        compose = next(command for command in runner.commands if "compose" in command)
        self.assertIn("--no-build", compose)
        self.assertIn("--no-recreate", compose)
        self.assertEqual(compose[compose.index("--env-file") + 1], "/tmp/vexa-test.env")
        self.assertEqual(compose[-3:], ["minio", "minio-init", "meeting-api"])

    def test_storage_canary_failure_after_endpoint_repair_is_nonzero(self):
        runner = FakeRunner()
        runner.network_attached = False
        runner.aliases = []
        runner.storage_always_fails = True

        self.assertEqual(self.run_health(runner, FakeAsrProbe([True])), 1)
        self.assertEqual(runner.connect_calls, 1)
        self.assertEqual(runner.storage_calls, 2)

    def test_container_and_project_names_are_overrideable(self):
        config = make_config()

        self.assertEqual(config.compose_project, "project")
        self.assertEqual(config.compose_env_file, Path("/tmp/vexa-test.env"))
        self.assertEqual(config.network_name, "net")
        self.assertEqual(config.minio_container, "minio-c")
        self.assertEqual(config.meeting_api_container, "meeting-c")
        self.assertEqual(config.collector_stream, "test-transcription-stream")
        self.assertEqual(config.collector_group, "test-collector-group")
        self.assertEqual(config.collector_timeout_seconds, 7.0)
        self.assertEqual(config.collector_poll_seconds, 0.2)
        self.assertEqual(config.collector_ack_ttl_seconds, 45)
        self.assertEqual(config.worker_containers, ("worker-a", "worker-b"))
        self.assertEqual(config.lb_container, "lb")


class HttpAsrProbeTests(unittest.TestCase):
    class Response:
        status = 200

        def __init__(self, payload):
            self.payload = json.dumps(payload).encode("utf-8")

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, traceback):
            del exc_type, exc, traceback

        def read(self, _limit):
            return self.payload

    def test_posts_repository_fixture_and_accepts_expected_output_shape(self):
        config = dataclasses.replace(
            make_config(),
            asr_expected_text="hello from vexa",
        )
        response = self.Response(
            {
                "text": "Hello from Vexa output health",
                "duration": 5.9,
                "segments": [{"text": "Hello from Vexa output health"}],
            }
        )

        with mock.patch.object(
            health.urllib.request, "urlopen", return_value=response
        ) as urlopen:
            health.HttpAsrProbe(config).check()

        request = urlopen.call_args.args[0]
        self.assertEqual(request.full_url, config.asr_url)
        self.assertIn(config.asr_fixture.read_bytes(), request.data)
        self.assertIn(b'name="file"; filename="health.wav"', request.data)

    def test_rejects_200_with_empty_transcript(self):
        response = self.Response(
            {
                "text": "",
                "duration": 5.9,
                "segments": [],
            }
        )

        with mock.patch.object(health.urllib.request, "urlopen", return_value=response):
            with self.assertRaises(health.AsrResponseError):
                health.HttpAsrProbe(make_config()).check()


class StorageCanaryProgramTests(unittest.TestCase):
    def execute_program(self, client):
        meeting_api = types.ModuleType("meeting_api")
        storage = types.ModuleType("meeting_api.storage")
        storage.create_storage_client = lambda: client
        previous_meeting = sys.modules.get("meeting_api")
        previous_storage = sys.modules.get("meeting_api.storage")
        sys.modules["meeting_api"] = meeting_api
        sys.modules["meeting_api.storage"] = storage
        output = io.StringIO()
        try:
            with contextlib.redirect_stdout(output):
                exec(health.STORAGE_CANARY_PROGRAM, {})
        finally:
            if previous_meeting is None:
                sys.modules.pop("meeting_api", None)
            else:
                sys.modules["meeting_api"] = previous_meeting
            if previous_storage is None:
                sys.modules.pop("meeting_api.storage", None)
            else:
                sys.modules["meeting_api.storage"] = previous_storage
        return output.getvalue()

    def test_canary_upload_read_compare_exists_and_delete(self):
        class Client:
            def __init__(self):
                self.calls = []
                self.exists = False
                self.payload = b""

            def upload_file(self, key, payload, content_type):
                self.calls.append(("upload", key, content_type))
                self.payload = payload
                self.exists = True
                return key

            def file_exists(self, key):
                self.calls.append(("exists", key))
                return self.exists

            def download_file(self, key):
                self.calls.append(("download", key))
                return self.payload

            def delete_file(self, key):
                self.calls.append(("delete", key))
                self.exists = False

        client = Client()
        output = self.execute_program(client)

        self.assertEqual(output.strip(), "storage-canary-ok")
        operations = [call[0] for call in client.calls]
        self.assertEqual(
            operations, ["upload", "exists", "download", "delete", "exists"]
        )
        keys = [call[1] for call in client.calls]
        self.assertTrue(all(key.startswith("health/output-health/") for key in keys))
        self.assertTrue(all(not key.startswith("recordings/") for key in keys))

    def test_canary_cleans_up_after_read_failure(self):
        class Client:
            def __init__(self):
                self.deleted = False
                self.exists = False

            def upload_file(self, key, payload, content_type):
                del payload, content_type
                self.exists = True
                return key

            def file_exists(self, key):
                del key
                return self.exists

            def download_file(self, key):
                del key
                raise ValueError("fake read failure")

            def delete_file(self, key):
                del key
                self.deleted = True
                self.exists = False

        client = Client()
        with self.assertRaises(SystemExit) as exited:
            self.execute_program(client)

        self.assertEqual(exited.exception.code, 1)
        self.assertTrue(client.deleted)


class WiringTests(unittest.TestCase):
    def test_boot_health_invokes_output_health(self):
        boot = (ROOT / "scripts/vexa-boot-health.sh").read_text()
        self.assertIn('python3 "$REPO_ROOT/scripts/vexa-output-health.py"', boot)
        self.assertNotIn('python3 "$REPO_ROOT/scripts/transcription-startup.py"', boot)

    def test_periodic_user_units_target_output_health_only(self):
        service = (ROOT / "deploy/systemd/vexa-output-health.service").read_text()
        timer = (ROOT / "deploy/systemd/vexa-output-health.timer").read_text()
        self.assertIn("scripts/vexa-output-health.py", service)
        self.assertIn("collector", service)
        self.assertNotIn("ensure-vexa-bot-image", service)
        self.assertIn("collector", timer)
        self.assertIn("Unit=vexa-output-health.service", timer)
        self.assertIn("Persistent=true", timer)


if __name__ == "__main__":
    unittest.main(verbosity=2)
