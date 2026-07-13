#!/usr/bin/env bash
# vexa-boot-health.sh — make Vexa healthy after a (re)boot, idempotently.
#
# Wired to boot via the systemd USER unit vexa-boot-health.service (the box has
# linger enabled, so user units run at boot with NO sudo). Safe to run by hand.
#
# Three independently-safe steps:
#   1. Wait for the Docker daemon to be ready (user units can start before it).
#   2. Ensure the vexa-bot image exists (rebuild if a `prune` removed it). This
#      is what keeps manual "Begin transcription" AND calendar auto-join working
#      — runtime-api spawns that image on demand, so a missing image => every
#      bot launch 500s with "Failed to start bot container".
#   3. If the GPU is healthy, bring the local transcription stack up in the
#      correct order (workers first, then restart the nginx LB so it resolves
#      the worker upstreams instead of crash-looping). If the GPU is NOT ready
#      (e.g. an NVIDIA driver/module mismatch still pending a reboot), skip
#      transcription cleanly rather than leave the LB crash-looping.
set -uo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
STATE_DIR="${HOME}/.local/state/vexa"
LOG="${STATE_DIR}/boot-health.log"
mkdir -p "$STATE_DIR"

log() { echo "[$(date -u +%FT%TZ)] $*" | tee -a "$LOG"; }

log "=== vexa-boot-health starting ==="

# 1. Wait for docker (up to ~90s).
for i in $(seq 1 30); do
  docker info >/dev/null 2>&1 && break
  [ "$i" -eq 1 ] && log "waiting for docker daemon..."
  sleep 3
done
if ! docker info >/dev/null 2>&1; then
  log "ERROR: docker daemon not ready after timeout; aborting"
  exit 1
fi

# 2. Ensure the bot image (manual join + calendar auto-join depend on it).
log "ensuring vexa-bot image present..."
if "$REPO_ROOT/scripts/ensure-vexa-bot-image.sh" >>"$LOG" 2>&1; then
  log "bot image OK"
else
  log "ERROR: ensure-vexa-bot-image failed (see log above)"
fi

# 3. Transcription — only when the GPU is actually usable.
if nvidia-smi >/dev/null 2>&1; then
  log "GPU healthy — bringing up local transcription stack..."
  if python3 "$REPO_ROOT/scripts/transcription-startup.py" >>"$LOG" 2>&1; then
    log "transcription bring-up completed"
  else
    log "WARN: transcription bring-up returned non-zero (see log above)"
  fi
else
  log "GPU not usable (driver/module mismatch or reboot still pending) — SKIPPING transcription bring-up"
fi

log "=== vexa-boot-health done ==="
