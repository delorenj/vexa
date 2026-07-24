"""Regression tests for configured Vexa bot image guarding."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "ensure-vexa-bot-image.sh"
COMPOSE = ROOT / "deploy" / "compose" / "docker-compose.yml"


def _fake_docker(tmp_path: Path) -> tuple[Path, Path]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    calls = tmp_path / "docker-calls"
    docker = bin_dir / "docker"
    docker.write_text(
        """#!/usr/bin/env bash
set -eu
printf '%s\\n' "$*" >> "$DOCKER_CALLS"
if [[ "$1 $2" == "image inspect" && "$3" == "${PRESENT_IMAGE:-}" ]]; then
  exit 0
fi
if [[ "$1" == "build" ]]; then
  exit 0
fi
exit 1
""",
        encoding="utf-8",
    )
    docker.chmod(0o755)
    return bin_dir, calls


def _run_guard(
    tmp_path: Path,
    env_file: str,
    *,
    present_image: str = "",
    browser_image: str | None = None,
) -> tuple[subprocess.CompletedProcess[str], list[str]]:
    repo = tmp_path / "repo"
    (repo / "services" / "vexa-bot").mkdir(parents=True)
    (repo / ".env").write_text(env_file, encoding="utf-8")
    bin_dir, calls = _fake_docker(tmp_path)

    env = {
        **os.environ,
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "DOCKER_CALLS": str(calls),
        "PRESENT_IMAGE": present_image,
        "VEXA_REPO_ROOT": str(repo),
    }
    env.pop("BROWSER_IMAGE", None)
    if browser_image is not None:
        env["BROWSER_IMAGE"] = browser_image

    result = subprocess.run(
        [str(SCRIPT)],
        capture_output=True,
        check=False,
        env=env,
        text=True,
    )
    recorded = calls.read_text(encoding="utf-8").splitlines() if calls.exists() else []
    return result, recorded


def test_guard_uses_browser_image_from_repo_env(tmp_path):
    result, calls = _run_guard(
        tmp_path,
        "IMAGE_TAG=dev\nBROWSER_IMAGE=vexaai/vexa-bot:dev\n",
        present_image="vexaai/vexa-bot:dev",
    )

    assert result.returncode == 0, result.stderr
    assert calls == ["image inspect vexaai/vexa-bot:dev"]
    assert "vexaai/vexa-bot:dev present" in result.stdout


def test_guard_process_override_wins_over_repo_env(tmp_path):
    result, calls = _run_guard(
        tmp_path,
        "BROWSER_IMAGE=vexaai/vexa-bot:dev\n",
        present_image="registry.example/bot:incident",
        browser_image="registry.example/bot:incident",
    )

    assert result.returncode == 0, result.stderr
    assert calls == ["image inspect registry.example/bot:incident"]


def test_guard_builds_the_configured_missing_tag(tmp_path):
    result, calls = _run_guard(
        tmp_path,
        'BROWSER_IMAGE="vexaai/vexa-bot:dev"\n',
    )

    assert result.returncode == 0, result.stderr
    assert calls == [
        "image inspect vexaai/vexa-bot:dev",
        (
            "build -t vexaai/vexa-bot:dev -f "
            f"{tmp_path}/repo/services/vexa-bot/Dockerfile "
            f"{tmp_path}/repo/services/vexa-bot"
        ),
    ]
    assert "built vexaai/vexa-bot:dev" in result.stdout


def test_compose_create_services_use_the_external_vexa_network():
    compose = COMPOSE.read_text(encoding="utf-8")
    active_compose = "\n".join(
        line for line in compose.splitlines() if not line.lstrip().startswith("#")
    )

    assert active_compose.count("DOCKER_NETWORK=${DOCKER_NETWORK:-vexa-network}") == 2
    assert "DOCKER_NETWORK=${COMPOSE_PROJECT_NAME:-vexa}_vexa" not in active_compose
    assert "name: vexa-network" in compose
