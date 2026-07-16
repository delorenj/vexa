#!/usr/bin/env python3
"""Regression checks for the production Vexa bot Node runtime contract."""

from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
DOCKERFILE = ROOT / "services" / "vexa-bot" / "Dockerfile"


def _stage(source: str, name: str) -> str:
    marker = f" AS {name}\n"
    start = source.index(marker) + len(marker)
    next_stage = source.find("\nFROM ", start)
    return source[start:] if next_stage == -1 else source[start:next_stage]


def test_builder_and_runtime_pin_node_20_from_native_stage():
    source = DOCKERFILE.read_text(encoding="utf-8")

    assert "FROM --platform=linux/amd64 node:20-bullseye AS native-builder" in source
    for name in ("ts-builder", "runtime"):
        stage = _stage(source, name)
        assert (
            "COPY --from=native-builder /usr/local/bin/node /usr/local/bin/node"
            in stage
        )
        assert (
            "COPY --from=native-builder /usr/local/lib/node_modules "
            "/usr/local/lib/node_modules"
        ) in stage
        assert "node --version | grep -Eq '^v20\\.'" in stage
