#!/usr/bin/env python3
"""Prove Vexa's collector output and prove/repair ASR and recording output.

This command is intentionally idempotent and safe for a user-systemd timer:

* healthy output paths perform canaries but no repair actions;
* collector health traverses the real Redis consumer group and never restarts it;
* ASR recovery is attempted at most once per invocation;
* storage repair starts only the scoped Compose consumer services and changes
  the MinIO network endpoint only when it is missing or lacks alias ``minio``;
* the storage canary uses ``create_storage_client`` inside meeting-api and
  always cleans up its unique ``health/output-health/`` object.
* durable recording/deferred-recovery backlog and late-live quarantine are
  hard failures; the timer reports them but never destroys or auto-acks data.

Container, project, network, service, fixture, URL, and timing defaults can be
overridden with the ``VEXA_OUTPUT_*`` environment variables consumed by
``Config.from_env``. Credentials are accepted only in process environment and
are never included in command arguments or logs.
"""

from __future__ import annotations

import fcntl
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Mapping, Optional, Protocol, Sequence

DEFAULT_ASR_EXPECTED_TEXT = (
    "Hello, this is a test of the transcription service. Can you hear me clearly?"
)

STORAGE_CANARY_PROGRAM = r"""import sys
import uuid

from meeting_api.storage import create_storage_client

key = "health/output-health/" + uuid.uuid4().hex + ".bin"
payload = ("vexa-output-health:" + uuid.uuid4().hex).encode("ascii")
client = None
failure_class = None

try:
    client = create_storage_client()
    uploaded_path = client.upload_file(key, payload, "application/octet-stream")
    if uploaded_path != key:
        raise RuntimeError("unexpected upload path")
    if not client.file_exists(key):
        raise RuntimeError("uploaded health object is absent")
    if client.download_file(key) != payload:
        raise RuntimeError("health object byte mismatch")
except Exception as exc:
    failure_class = type(exc).__name__
finally:
    if client is not None:
        try:
            client.delete_file(key)
            if client.file_exists(key):
                raise RuntimeError("health object still exists after delete")
        except Exception as exc:
            if failure_class is None:
                failure_class = type(exc).__name__

if failure_class is not None:
    print("storage-canary-error:" + failure_class)
    sys.exit(1)

print("storage-canary-ok")
"""

COLLECTOR_CANARY_PROGRAM = r"""import json
import sys

from redis import Redis

from meeting_api.collector.canary import run_collector_canary_probe
from meeting_api.config import REDIS_URL

settings = json.loads(__COLLECTOR_SETTINGS_JSON__)
client = None
failure_class = None

try:
    client = Redis.from_url(
        REDIS_URL,
        decode_responses=True,
        socket_timeout=settings["timeout_seconds"] + 5.0,
        socket_connect_timeout=5.0,
    )
    run_collector_canary_probe(
        client,
        stream=settings["stream"],
        group=settings["group"],
        timeout_seconds=settings["timeout_seconds"],
        poll_seconds=settings["poll_seconds"],
        ack_ttl_seconds=settings["ack_ttl_seconds"],
    )
except Exception as exc:
    failure_class = type(exc).__name__
finally:
    if client is not None:
        try:
            client.close()
        except Exception as exc:
            if failure_class is None:
                failure_class = type(exc).__name__

if failure_class is not None:
    print("collector-canary-error:" + failure_class)
    sys.exit(1)

print("collector-canary-ok")
"""

RECOVERY_STATE_PROGRAM = r"""import asyncio
import sys

import redis.asyncio as aioredis

from meeting_api.collector.db_writer import (
    COLLECTOR_INVALID_QUARANTINE_INDEX,
    DEFERRED_LIVE_QUARANTINE_INDEX,
)
from meeting_api.config import REDIS_URL
from meeting_api.deferred_transcription import deferred_transcription_health
from meeting_api.recordings import get_recording_spool


async def check_recovery_state():
    spool = await asyncio.to_thread(get_recording_spool().health)
    if spool.get("status") != "ok":
        raise RuntimeError("recording spool backlog")

    deferred = await deferred_transcription_health()
    if deferred.get("status") != "ok":
        raise RuntimeError("deferred transcription backlog")

    client = aioredis.from_url(
        REDIS_URL,
        decode_responses=True,
        socket_timeout=10,
        socket_connect_timeout=5,
    )
    try:
        quarantine_indexes = (
            DEFERRED_LIVE_QUARANTINE_INDEX,
            COLLECTOR_INVALID_QUARANTINE_INDEX,
        )
        for quarantine_index in quarantine_indexes:
            if int(await client.scard(quarantine_index)) != 0:
                raise RuntimeError("transcript quarantine")
    finally:
        await client.aclose()


try:
    asyncio.run(check_recovery_state())
except Exception as exc:
    print("recovery-health-error:" + type(exc).__name__)
    sys.exit(1)

print("recovery-health-ok")
"""


class OutputHealthError(RuntimeError):
    """Base class whose type name is safe to emit in status logs."""


class CommandBoundaryError(OutputHealthError):
    pass


class AsrTransportError(OutputHealthError):
    pass


class AsrHttpError(OutputHealthError):
    pass


class AsrResponseError(OutputHealthError):
    pass


class AsrOutputUnhealthy(OutputHealthError):
    pass


class StorageCanaryError(OutputHealthError):
    pass


class StorageOutputUnhealthy(OutputHealthError):
    pass


class CollectorCanaryError(OutputHealthError):
    pass


class CollectorOutputUnhealthy(OutputHealthError):
    pass


class RecoveryStateProbeError(OutputHealthError):
    pass


class RecoveryOutputUnhealthy(OutputHealthError):
    pass


class NetworkRepairError(OutputHealthError):
    pass


class ComposeRepairError(OutputHealthError):
    pass


@dataclass(frozen=True)
class CommandResult:
    returncode: int
    stdout: str = ""
    stderr: str = ""


class Runner(Protocol):
    def run(
        self,
        args: Sequence[str],
        *,
        input_text: Optional[str] = None,
        timeout: Optional[float] = None,
        cwd: Optional[Path] = None,
    ) -> CommandResult: ...


class SubprocessRunner:
    def run(
        self,
        args: Sequence[str],
        *,
        input_text: Optional[str] = None,
        timeout: Optional[float] = None,
        cwd: Optional[Path] = None,
    ) -> CommandResult:
        try:
            completed = subprocess.run(
                list(args),
                input=input_text,
                capture_output=True,
                text=True,
                timeout=timeout,
                cwd=str(cwd) if cwd else None,
                check=False,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            raise CommandBoundaryError from exc
        return CommandResult(completed.returncode, completed.stdout, completed.stderr)


@dataclass(frozen=True)
class Config:
    repo_root: Path
    docker_bin: str
    python_bin: str
    compose_file: Path
    compose_env_file: Path
    compose_project: str
    network_name: str
    minio_container: str
    meeting_api_container: str
    collector_stream: str
    collector_group: str
    collector_timeout_seconds: float
    collector_poll_seconds: float
    collector_ack_ttl_seconds: int
    worker_containers: tuple[str, str]
    lb_container: str
    minio_service: str
    minio_init_service: str
    meeting_api_service: str
    recovery_script: Path
    asr_url: str
    asr_fixture: Path
    asr_model: str
    asr_token: str
    asr_expected_text: str
    asr_min_words: int
    asr_timeout_seconds: float
    wait_seconds: float
    poll_seconds: float
    command_timeout_seconds: float

    @classmethod
    def from_env(
        cls,
        env: Optional[Mapping[str, str]] = None,
        repo_root: Optional[Path] = None,
    ) -> "Config":
        values = os.environ if env is None else env
        root = (repo_root or Path(__file__).resolve().parents[1]).resolve()

        def value(name: str, default: str) -> str:
            return values.get(name, default)

        return cls(
            repo_root=root,
            docker_bin=value("VEXA_OUTPUT_DOCKER_BIN", "docker"),
            python_bin=value("VEXA_OUTPUT_PYTHON_BIN", sys.executable or "python3"),
            compose_file=Path(
                value(
                    "VEXA_OUTPUT_COMPOSE_FILE",
                    str(root / "deploy/compose/docker-compose.yml"),
                )
            ),
            compose_env_file=Path(
                value("VEXA_OUTPUT_COMPOSE_ENV_FILE", str(root / ".env"))
            ),
            compose_project=value("VEXA_OUTPUT_COMPOSE_PROJECT", "vexa"),
            network_name=value("VEXA_OUTPUT_NETWORK", "vexa-network"),
            minio_container=value("VEXA_OUTPUT_MINIO_CONTAINER", "vexa-minio-1"),
            meeting_api_container=value(
                "VEXA_OUTPUT_MEETING_API_CONTAINER", "vexa-meeting-api-1"
            ),
            collector_stream=value(
                "VEXA_OUTPUT_COLLECTOR_STREAM", "transcription_segments"
            ),
            collector_group=value("VEXA_OUTPUT_COLLECTOR_GROUP", "collector_group"),
            collector_timeout_seconds=min(
                120.0,
                max(
                    1.0,
                    float(value("VEXA_OUTPUT_COLLECTOR_TIMEOUT_SECONDS", "20")),
                ),
            ),
            collector_poll_seconds=min(
                5.0,
                max(
                    0.05,
                    float(value("VEXA_OUTPUT_COLLECTOR_POLL_SECONDS", "0.25")),
                ),
            ),
            collector_ack_ttl_seconds=min(
                300,
                max(
                    1,
                    int(value("VEXA_OUTPUT_COLLECTOR_ACK_TTL_SECONDS", "60")),
                ),
            ),
            worker_containers=(
                value("VEXA_OUTPUT_WORKER_1_CONTAINER", "transcription-worker-1"),
                value("VEXA_OUTPUT_WORKER_2_CONTAINER", "transcription-worker-2"),
            ),
            lb_container=value("VEXA_OUTPUT_LB_CONTAINER", "transcription-lb"),
            minio_service=value("VEXA_OUTPUT_MINIO_SERVICE", "minio"),
            minio_init_service=value("VEXA_OUTPUT_MINIO_INIT_SERVICE", "minio-init"),
            meeting_api_service=value("VEXA_OUTPUT_MEETING_API_SERVICE", "meeting-api"),
            recovery_script=Path(
                value(
                    "VEXA_OUTPUT_TRANSCRIPTION_RECOVERY",
                    str(root / "scripts/transcription-startup.py"),
                )
            ),
            asr_url=value(
                "VEXA_OUTPUT_ASR_URL",
                "http://127.0.0.1:8083/v1/audio/transcriptions",
            ),
            asr_fixture=Path(
                value(
                    "VEXA_OUTPUT_ASR_FIXTURE",
                    str(root / "services/transcription-service/tests/test_audio.wav"),
                )
            ),
            asr_model=value("VEXA_OUTPUT_ASR_MODEL", "whisper-1"),
            asr_token=value(
                "VEXA_OUTPUT_ASR_TOKEN",
                values.get("TRANSCRIPTION_SERVICE_TOKEN", ""),
            ),
            asr_expected_text=value(
                "VEXA_OUTPUT_ASR_EXPECTED_TEXT",
                DEFAULT_ASR_EXPECTED_TEXT,
            ),
            asr_min_words=max(1, int(value("VEXA_OUTPUT_ASR_MIN_WORDS", "3"))),
            asr_timeout_seconds=max(
                1.0, float(value("VEXA_OUTPUT_ASR_TIMEOUT_SECONDS", "120"))
            ),
            wait_seconds=max(0.0, float(value("VEXA_OUTPUT_WAIT_SECONDS", "300"))),
            poll_seconds=max(0.1, float(value("VEXA_OUTPUT_POLL_SECONDS", "5"))),
            command_timeout_seconds=max(
                1.0, float(value("VEXA_OUTPUT_COMMAND_TIMEOUT_SECONDS", "900"))
            ),
        )


def build_collector_canary_program(config: Config) -> str:
    """Build stdin-only probe source without embedding credentials or tokens."""

    settings = json.dumps(
        {
            "stream": config.collector_stream,
            "group": config.collector_group,
            "timeout_seconds": config.collector_timeout_seconds,
            "poll_seconds": config.collector_poll_seconds,
            "ack_ttl_seconds": config.collector_ack_ttl_seconds,
        },
        separators=(",", ":"),
        sort_keys=True,
    )
    return COLLECTOR_CANARY_PROGRAM.replace(
        "__COLLECTOR_SETTINGS_JSON__",
        repr(settings),
    )


class AsrProbe(Protocol):
    def check(self) -> None: ...


class HttpAsrProbe:
    MAX_RESPONSE_BYTES = 2 * 1024 * 1024

    def __init__(self, config: Config):
        self.config = config

    @staticmethod
    def _normalized(text: str) -> str:
        return " ".join(re.findall(r"[\w']+", text.casefold()))

    def _multipart_body(self) -> tuple[bytes, str]:
        try:
            audio = self.config.asr_fixture.read_bytes()
        except OSError as exc:
            raise AsrTransportError from exc

        boundary = "vexa-output-health-" + uuid.uuid4().hex
        chunks: list[bytes] = []

        def add_field(name: str, value: str) -> None:
            chunks.extend(
                [
                    f"--{boundary}\r\n".encode("ascii"),
                    f'Content-Disposition: form-data; name="{name}"\r\n\r\n'.encode(
                        "ascii"
                    ),
                    value.encode("utf-8"),
                    b"\r\n",
                ]
            )

        add_field("model", self.config.asr_model)
        add_field("response_format", "verbose_json")
        chunks.extend(
            [
                f"--{boundary}\r\n".encode("ascii"),
                b'Content-Disposition: form-data; name="file"; filename="health.wav"\r\n',
                b"Content-Type: audio/wav\r\n\r\n",
                audio,
                b"\r\n",
                f"--{boundary}--\r\n".encode("ascii"),
            ]
        )
        return b"".join(chunks), boundary

    def check(self) -> None:
        body, boundary = self._multipart_body()
        headers = {
            "Accept": "application/json",
            "Content-Type": f"multipart/form-data; boundary={boundary}",
            "User-Agent": "vexa-output-health/1",
        }
        if self.config.asr_token:
            headers["Authorization"] = "Bearer " + self.config.asr_token

        request = urllib.request.Request(
            self.config.asr_url,
            data=body,
            headers=headers,
            method="POST",
        )
        try:
            with urllib.request.urlopen(
                request,
                timeout=self.config.asr_timeout_seconds,
            ) as response:
                status = getattr(response, "status", 200)
                raw = response.read(self.MAX_RESPONSE_BYTES + 1)
        except urllib.error.HTTPError as exc:
            try:
                exc.read(self.MAX_RESPONSE_BYTES + 1)
            except Exception:
                pass
            raise AsrHttpError from exc
        except (OSError, urllib.error.URLError) as exc:
            raise AsrTransportError from exc

        if status != 200 or len(raw) > self.MAX_RESPONSE_BYTES:
            raise AsrResponseError
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise AsrResponseError from exc
        if not isinstance(payload, dict):
            raise AsrResponseError

        text = payload.get("text")
        if not isinstance(text, str) or not text.strip():
            raise AsrResponseError
        normalized = self._normalized(text)
        if len(normalized.split()) < self.config.asr_min_words:
            raise AsrResponseError
        duration = payload.get("duration")
        if (
            isinstance(duration, bool)
            or not isinstance(duration, (int, float))
            or duration <= 0
        ):
            raise AsrResponseError
        segments = payload.get("segments")
        if not isinstance(segments, list) or not segments:
            raise AsrResponseError
        if not any(
            isinstance(segment, dict)
            and isinstance(segment.get("text"), str)
            and segment["text"].strip()
            for segment in segments
        ):
            raise AsrResponseError
        if self.config.asr_expected_text:
            expected = self._normalized(self.config.asr_expected_text)
            if not expected or expected not in normalized:
                raise AsrResponseError


@dataclass(frozen=True)
class StorageTopology:
    minio_running: bool
    consumer_running: bool
    endpoint_attached: bool
    endpoint_has_alias: bool

    @property
    def healthy(self) -> bool:
        return (
            self.minio_running
            and self.consumer_running
            and self.endpoint_attached
            and self.endpoint_has_alias
        )


class OutputHealth:
    def __init__(
        self,
        config: Config,
        runner: Runner,
        asr_probe: AsrProbe,
        *,
        sleep: Callable[[float], None] = time.sleep,
        monotonic: Callable[[], float] = time.monotonic,
    ):
        self.config = config
        self.runner = runner
        self.asr_probe = asr_probe
        self.sleep = sleep
        self.monotonic = monotonic

    @staticmethod
    def _status(component: str, status: str) -> None:
        print(f"vexa-output-health component={component} status={status}", flush=True)

    @staticmethod
    def _repair(component: str, action: str) -> None:
        print(f"vexa-output-health component={component} repair={action}", flush=True)

    @staticmethod
    def _error(component: str, exc: BaseException) -> None:
        print(
            f"vexa-output-health component={component} status=failed error={type(exc).__name__}",
            flush=True,
        )

    def _run(self, args: Sequence[str], **kwargs: object) -> CommandResult:
        return self.runner.run(args, **kwargs)

    def _container_state(self, container: str) -> Optional[dict]:
        result = self._run(
            [
                self.config.docker_bin,
                "inspect",
                "--format",
                "{{json .State}}",
                container,
            ],
            timeout=30,
        )
        if result.returncode != 0:
            return None
        try:
            state = json.loads(result.stdout)
        except json.JSONDecodeError:
            return None
        return state if isinstance(state, dict) else None

    def _container_ready(self, container: str, *, require_health: bool) -> bool:
        state = self._container_state(container)
        if not state or state.get("Status") != "running":
            return False
        health = state.get("Health")
        if require_health:
            return isinstance(health, dict) and health.get("Status") == "healthy"
        if isinstance(health, dict):
            return health.get("Status") == "healthy"
        return True

    def _workers_healthy(self) -> bool:
        return all(
            self._container_ready(container, require_health=True)
            for container in self.config.worker_containers
        )

    def _asr_stack_ready(self) -> bool:
        return self._workers_healthy() and self._container_ready(
            self.config.lb_container,
            require_health=False,
        )

    def _probe_asr(self) -> Optional[BaseException]:
        try:
            self.asr_probe.check()
        except Exception as exc:
            return exc
        return None

    def _wait_until(self, predicate: Callable[[], bool]) -> bool:
        deadline = self.monotonic() + self.config.wait_seconds
        while True:
            if predicate():
                return True
            now = self.monotonic()
            if now >= deadline:
                return False
            self.sleep(min(self.config.poll_seconds, max(0.0, deadline - now)))

    def ensure_asr(self) -> None:
        workers_healthy = self._workers_healthy()
        initial_error = self._probe_asr()
        if workers_healthy and initial_error is None:
            self._status("asr", "healthy")
            return

        self._status("asr", "degraded")
        self._repair("asr", "transcription_recovery_once")
        try:
            recovery = self._run(
                [self.config.python_bin, str(self.config.recovery_script)],
                timeout=self.config.command_timeout_seconds,
                cwd=self.config.repo_root,
            )
            if recovery.returncode != 0:
                self._status("asr_recovery", "command_failed")
        except CommandBoundaryError as exc:
            self._error("asr_recovery", exc)

        stack_ready = self._wait_until(self._asr_stack_ready)
        final_error = self._probe_asr()
        if not stack_ready or final_error is not None:
            raise AsrOutputUnhealthy
        self._status("asr", "recovered")

    def _collector_canary(self) -> Optional[BaseException]:
        if not self._container_ready(
            self.config.meeting_api_container,
            require_health=False,
        ):
            return CollectorCanaryError()
        try:
            result = self._run(
                [
                    self.config.docker_bin,
                    "exec",
                    "-i",
                    self.config.meeting_api_container,
                    "python",
                    "-",
                ],
                input_text=build_collector_canary_program(self.config),
                timeout=self.config.collector_timeout_seconds + 10.0,
            )
        except CommandBoundaryError as exc:
            return exc
        if result.returncode != 0:
            return CollectorCanaryError()
        if "collector-canary-ok" not in result.stdout.splitlines():
            return CollectorCanaryError()
        return None

    def ensure_collector(self) -> None:
        canary_error = self._collector_canary()
        if canary_error is not None:
            raise CollectorOutputUnhealthy from canary_error
        self._status("collector", "healthy")

    def _recovery_state_probe(self) -> Optional[BaseException]:
        if not self._container_ready(
            self.config.meeting_api_container,
            require_health=False,
        ):
            return RecoveryStateProbeError()
        try:
            result = self._run(
                [
                    self.config.docker_bin,
                    "exec",
                    "-i",
                    self.config.meeting_api_container,
                    "python",
                    "-",
                ],
                input_text=RECOVERY_STATE_PROGRAM,
                timeout=self.config.collector_timeout_seconds + 20.0,
            )
        except CommandBoundaryError as exc:
            return exc
        if result.returncode != 0:
            return RecoveryStateProbeError()
        if "recovery-health-ok" not in result.stdout.splitlines():
            return RecoveryStateProbeError()
        return None

    def ensure_recovery_state(self) -> None:
        probe_error = self._recovery_state_probe()
        if probe_error is not None:
            raise RecoveryOutputUnhealthy from probe_error
        self._status("recovery", "healthy")

    def _network_entry(self) -> Optional[dict]:
        result = self._run(
            [
                self.config.docker_bin,
                "inspect",
                "--format",
                "{{json .NetworkSettings.Networks}}",
                self.config.minio_container,
            ],
            timeout=30,
        )
        if result.returncode != 0:
            return None
        try:
            networks = json.loads(result.stdout)
        except json.JSONDecodeError:
            return None
        if not isinstance(networks, dict):
            return None
        entry = networks.get(self.config.network_name)
        return entry if isinstance(entry, dict) else None

    @staticmethod
    def _aliases(entry: Optional[dict]) -> tuple[str, ...]:
        if not entry:
            return ()
        aliases = entry.get("Aliases")
        if not isinstance(aliases, list):
            return ()
        return tuple(alias for alias in aliases if isinstance(alias, str) and alias)

    def _storage_topology(self) -> StorageTopology:
        entry = self._network_entry()
        aliases = self._aliases(entry)
        return StorageTopology(
            minio_running=self._container_ready(
                self.config.minio_container,
                require_health=False,
            ),
            consumer_running=self._container_ready(
                self.config.meeting_api_container,
                require_health=False,
            ),
            endpoint_attached=entry is not None,
            endpoint_has_alias="minio" in aliases,
        )

    def _storage_canary(self) -> Optional[BaseException]:
        if not self._container_ready(
            self.config.meeting_api_container,
            require_health=False,
        ):
            return StorageCanaryError()
        try:
            result = self._run(
                [
                    self.config.docker_bin,
                    "exec",
                    "-i",
                    self.config.meeting_api_container,
                    "python",
                    "-",
                ],
                input_text=STORAGE_CANARY_PROGRAM,
                timeout=self.config.asr_timeout_seconds,
            )
        except CommandBoundaryError as exc:
            return exc
        if result.returncode != 0:
            return StorageCanaryError()
        if "storage-canary-ok" not in result.stdout.splitlines():
            return StorageCanaryError()
        return None

    def _compose_up_storage(self) -> None:
        self._repair("storage", "compose_consumer_services_start")
        result = self._run(
            [
                self.config.docker_bin,
                "compose",
                "--env-file",
                str(self.config.compose_env_file),
                "--project-name",
                self.config.compose_project,
                "--project-directory",
                str(self.config.compose_file.parent),
                "--file",
                str(self.config.compose_file),
                "up",
                "--detach",
                "--no-build",
                "--no-recreate",
                self.config.minio_service,
                self.config.minio_init_service,
                self.config.meeting_api_service,
            ],
            timeout=self.config.command_timeout_seconds,
            cwd=self.config.repo_root,
        )
        if result.returncode != 0:
            raise ComposeRepairError

    def _connect_minio(self, aliases: Sequence[str], entry: Optional[dict]) -> None:
        command = [self.config.docker_bin, "network", "connect"]
        for alias in dict.fromkeys((*aliases, "minio")):
            command.extend(["--alias", alias])

        ipam = entry.get("IPAMConfig") if entry else None
        if isinstance(ipam, dict):
            ipv4 = ipam.get("IPv4Address")
            ipv6 = ipam.get("IPv6Address")
            if isinstance(ipv4, str) and ipv4:
                command.extend(["--ip", ipv4])
            if isinstance(ipv6, str) and ipv6:
                command.extend(["--ip6", ipv6])

        command.extend([self.config.network_name, self.config.minio_container])
        result = self._run(command, timeout=30)
        if result.returncode == 0:
            return
        # A concurrent health invocation may have completed the same repair.
        if "minio" in self._aliases(self._network_entry()):
            return
        # A single retry also restores an endpoint after a transient daemon race.
        retry = self._run(command, timeout=30)
        if retry.returncode != 0 and "minio" not in self._aliases(
            self._network_entry()
        ):
            raise NetworkRepairError

    def _repair_minio_endpoint(self) -> bool:
        entry = self._network_entry()
        aliases = self._aliases(entry)
        if entry is not None and "minio" in aliases:
            return False

        if entry is None:
            self._repair("storage", "minio_network_connect")
            self._connect_minio((), None)
            return True

        self._repair("storage", "minio_alias_reconnect")
        disconnect = self._run(
            [
                self.config.docker_bin,
                "network",
                "disconnect",
                self.config.network_name,
                self.config.minio_container,
            ],
            timeout=30,
        )
        if disconnect.returncode != 0:
            current = self._network_entry()
            if "minio" in self._aliases(current):
                return True
            raise NetworkRepairError
        self._connect_minio(aliases, entry)
        return True

    def ensure_storage(self) -> None:
        initial_canary_error = self._storage_canary()
        topology = self._storage_topology()
        if initial_canary_error is None and topology.healthy:
            self._status("storage", "healthy")
            return

        self._status("storage", "degraded")
        repaired = False
        if not topology.minio_running or not topology.consumer_running:
            self._compose_up_storage()
            repaired = True
            self._wait_until(
                lambda: (
                    self._container_ready(
                        self.config.minio_container,
                        require_health=False,
                    )
                    and self._container_ready(
                        self.config.meeting_api_container,
                        require_health=False,
                    )
                )
            )

        if self._repair_minio_endpoint():
            repaired = True

        if not repaired:
            raise StorageOutputUnhealthy

        topology_ready = self._wait_until(lambda: self._storage_topology().healthy)
        final_canary_error = self._storage_canary()
        if not topology_ready or final_canary_error is not None:
            raise StorageOutputUnhealthy
        self._status("storage", "recovered")

    def run(self) -> int:
        failed = False
        try:
            self.ensure_asr()
        except Exception as exc:
            failed = True
            self._error("asr", exc)

        try:
            self.ensure_storage()
        except Exception as exc:
            failed = True
            self._error("storage", exc)

        # Storage owns the safe meeting-api start/repair path. Probe the
        # collector afterward so a stopped consumer can recover and prove its
        # real Redis output in this same invocation.
        try:
            self.ensure_collector()
        except Exception as exc:
            failed = True
            self._error("collector", exc)

        # Durable backlogs and quarantined late-live payloads require explicit
        # operator action. Never auto-delete, auto-ack, or hide them here.
        try:
            self.ensure_recovery_state()
        except Exception as exc:
            failed = True
            self._error("recovery", exc)

        self._status("overall", "failed" if failed else "healthy")
        return 1 if failed else 0


def _lock_path() -> Path:
    override = os.environ.get("VEXA_OUTPUT_LOCK_FILE")
    if override:
        return Path(override)
    runtime_dir = os.environ.get("XDG_RUNTIME_DIR")
    if runtime_dir:
        return Path(runtime_dir) / "vexa-output-health.lock"
    return Path.home() / ".local/state/vexa/output-health.lock"


def main() -> int:
    lock_path = _lock_path()
    try:
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        lock_file = lock_path.open("a+", encoding="utf-8")
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        OutputHealth._status("overall", "already_running")
        return 0
    except OSError as exc:
        OutputHealth._error("overall", exc)
        return 1

    try:
        config = Config.from_env()
        health = OutputHealth(config, SubprocessRunner(), HttpAsrProbe(config))
        return health.run()
    except Exception as exc:
        OutputHealth._error("overall", exc)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
