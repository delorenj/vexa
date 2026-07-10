#!/usr/bin/env bash
# ensure-vexa-bot-image.sh — guarantee the meeting-bot image exists.
#
# WHY THIS EXISTS
#   vexaai/vexa-bot:latest is NOT a docker-compose service. runtime-api
#   spawns it on demand via the Docker socket. Between meetings no container
#   references it, so a `docker system/image prune -a` (e.g. a maintenance
#   sweep) silently reaps it. When that happens, EVERY "Begin transcription"
#   click AND every calendar auto-join fails with:
#       500 {"detail":"Failed to start bot container"}
#   because Docker returns 404 on /containers/create for a missing image.
#
#   This guard makes the image's presence self-healing: run it on boot (see
#   deploy/systemd/) or before relying on bots. It builds LOCALLY so local
#   Zoom/join.ts customizations are preserved (never pull upstream).
#
# USAGE
#   scripts/ensure-vexa-bot-image.sh            # build only if missing
#   scripts/ensure-vexa-bot-image.sh --force    # always rebuild
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
IMAGE="${BROWSER_IMAGE:-vexaai/vexa-bot:latest}"
DOCKERFILE="$REPO_ROOT/services/vexa-bot/Dockerfile"
CONTEXT="$REPO_ROOT/services/vexa-bot"

force=0
[[ "${1:-}" == "--force" ]] && force=1

if [[ "$force" -eq 0 ]] && docker image inspect "$IMAGE" >/dev/null 2>&1; then
  echo "[ensure-vexa-bot-image] $IMAGE present — nothing to do."
  exit 0
fi

echo "[ensure-vexa-bot-image] $IMAGE missing (or --force) — building from source..."
# The Zoom NATIVE SDK step (-lmeetingsdk) is expected to skip when the
# proprietary SDK binary is absent; the Zoom WEB client path is unaffected.
docker build -t "$IMAGE" -f "$DOCKERFILE" "$CONTEXT"
echo "[ensure-vexa-bot-image] built $IMAGE."
