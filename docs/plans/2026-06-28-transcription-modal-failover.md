# Local-to-Modal Transcription Failover Plan

> **For Hermes:** Use `subagent-driven-development` to implement this plan task-by-task.

**Goal:** Keep Vexa transcription available when the local GPU worker is absent or busy, while eliminating duplicate local VRAM burn on the single-GPU host.

**Architecture:** Keep exactly one local `transcription-service` GPU worker on the home machine. Add a Modal-hosted fallback that runs the same OpenAI-compatible `/v1/audio/transcriptions` API. Update the Vexa bot transcription client to try local first, then fail over to Modal on network failure / 5xx / 429 / 503 / timeout, with a short cooldown before probing local again.

**Tech Stack:** FastAPI, faster-whisper, Docker Compose, TypeScript client failover logic, Modal ASGI/web function on GPU.

---

## Decisions locked in

- This machine will **not** run two local transcription GPU workers anymore.
- Safety failover moves to **Modal**, not a second local worker.
- Fallback is **client-side** in `vexa-bot`, not Nginx-side, so requests can route to a different infrastructure domain.
- Local stays the preferred primary for low latency.
- Modal may cold start on first use; that is acceptable.

## Success criteria

1. Local stack runs with **one** GPU worker only.
2. Vexa bot can transcribe successfully when local is healthy.
3. If local worker is stopped or returns busy/unavailable, Vexa bot retries against Modal automatically.
4. The fallback preserves the same response contract: `text`, `language`, `duration`, `segments`, and optional `words` timestamps.
5. Operator can intentionally stop the local transcription worker to free VRAM and still get working voice/transcription via Modal.

## Out of scope

- Multi-GPU local scaling.
- Nginx load balancing across local + Modal.
- A permanent always-warm Modal container by default. That can be tuned later with `min_containers` if cold starts become annoying.

---

## Task 1: Reduce local transcription stack to one worker

**Objective:** Remove duplicate local GPU model residency.

**Files:**
- Modify: `services/transcription-service/docker-compose.yml`
- Modify: `services/transcription-service/nginx.conf`
- Modify: `services/transcription-service/README.md`

**Changes:**
- Keep `transcription-api` and `transcription-worker-1`.
- Remove `transcription-worker-2` from active compose services.
- Remove worker-2 from Nginx upstream.
- Update docs so one-worker local is the default and extra local workers are no longer the recommended single-host setup.

**Verification:**
- `docker compose -f services/transcription-service/docker-compose.yml up -d`
- `docker compose -f services/transcription-service/docker-compose.yml ps`
- `nvidia-smi` shows only one transcription worker process on GPU.

**Commit message:**
- `refactor: default local transcription stack to one gpu worker`

---

## Task 2: Refactor transcription service for shared local + Modal serving

**Objective:** Make the same FastAPI app reusable in Docker and Modal.

**Files:**
- Modify: `services/transcription-service/main.py`
- Create: `services/transcription-service/app_factory.py` *(or similar extraction file if cleaner)*
- Modify: `services/transcription-service/Dockerfile`
- Modify: `services/transcription-service/requirements.txt` *(only if Modal-serving deps need explicit pinning; avoid unnecessary churn)*

**Changes:**
- Extract app construction and model startup into importable code.
- Preserve the existing `/health` and `/v1/audio/transcriptions` contract.
- Ensure the service can run either:
  - locally via existing Docker command, or
  - remotely inside Modal via ASGI/web serving.
- Add backend identity fields to `/health` such as `backend`, `worker_id`, and maybe `environment`, without breaking existing clients.

**Verification:**
- Local Docker still boots and passes health check.
- `curl http://localhost:8083/health`
- Existing hot test still works: `bash services/transcription-service/tests/test_hot.sh --verify`

**Commit message:**
- `refactor: extract transcription app for shared local and modal serving`

---

## Task 3: Add a Modal-hosted transcription app

**Objective:** Stand up the fallback backend on Modal using the same OpenAI-compatible API.

**Files:**
- Create: `services/transcription-service/modal_app.py`
- Create: `services/transcription-service/modal.README.md` *(or fold into main README if simpler)*
- Optionally create: `services/transcription-service/modal-entrypoint.sh` *(only if needed; prefer pure Python)*

**Changes:**
- Build a Modal app that serves the FastAPI ASGI app.
- Use a GPU type appropriate for `large-v3-turbo` INT8; start with a modest GPU class and tune later.
- Use Modal features appropriate for cold-start tolerance and burst handling:
  - ASGI/web app serving
  - `scaledown_window` > default so follow-up requests stay warm a bit longer
  - optional `buffer_containers` if burst behavior is ugly
  - keep `min_containers=0` initially unless real-world latency proves too annoying
- Inject auth token/secrets through Modal secrets/env, not hardcoded values.
- Reuse the same API token semantics as local if practical; if not, allow distinct fallback token config.

**Verification:**
- Deploy Modal app successfully.
- Capture the deployed HTTPS URL.
- `curl <modal-url>/health`
- `curl -X POST <modal-url>/v1/audio/transcriptions ...` against a known test WAV returns valid JSON.

**Commit message:**
- `feat: add modal-hosted transcription fallback service`

---

## Task 4: Add primary/fallback routing to the Vexa bot transcription client

**Objective:** Make callers fail over automatically when local is down, overloaded, or intentionally stopped.

**Files:**
- Modify: `services/vexa-bot/core/src/services/transcription-client.ts`
- Modify: `services/vexa-bot/core/src/index.ts`
- Modify: `services/vexa-bot/core/src/types.ts`
- Modify: `services/vexa-bot/core/src/docker.ts`

**Changes:**
- Extend client config to support:
  - `primaryServiceUrl`
  - `fallbackServiceUrl`
  - `primaryApiToken`
  - `fallbackApiToken` (or default to primary token if shared)
  - `primaryTimeoutMs`
  - `fallbackCooldownMs` or `primaryRecoveryProbeMs`
- Routing policy:
  1. Try local primary first.
  2. On timeout, network error, HTTP `429`, `500`, `502`, `503`, or connection refusal, try Modal fallback.
  3. Cache primary failure for a short cooldown so repeated chunks do not stall on a dead local worker every time.
  4. After cooldown, probe local again and fail back automatically when healthy.
- Keep logs explicit: `primary`, `fallback`, `failback`, `cooldown active`.
- Preserve request payload compatibility, especially word timestamps and prompt continuity.

**Verification:**
- Normal case: local only, no fallback used.
- Failure case: stop local worker, confirm client logs fallback use and transcription still succeeds.
- Recovery case: restart local worker, confirm traffic returns to local after cooldown/probe.

**Commit message:**
- `feat: add modal failover for transcription client`

---

## Task 5: Add config surface for operators

**Objective:** Make the routing tunable without code edits.

**Files:**
- Modify: relevant Vexa env/example files that currently define transcription URL/token
- Modify: `services/transcription-service/.env.example` *(if shared docs need fallback references)*
- Modify: any deploy compose/env docs for `vexa-bot`

**Config to add:**
- `TRANSCRIPTION_SERVICE_URL` (primary local)
- `TRANSCRIPTION_SERVICE_TOKEN`
- `TRANSCRIPTION_FALLBACK_SERVICE_URL`
- `TRANSCRIPTION_FALLBACK_SERVICE_TOKEN`
- `TRANSCRIPTION_PRIMARY_TIMEOUT_MS`
- `TRANSCRIPTION_PRIMARY_RECOVERY_PROBE_MS`
- `TRANSCRIPTION_FAILOVER_COOLDOWN_MS`

**Verification:**
- Bot starts with only primary configured.
- Bot starts with primary + fallback configured.
- Misconfigured fallback fails loudly in logs, not silently.

**Commit message:**
- `docs: add transcription failover configuration`

---

## Task 6: Add regression tests for fallback behavior

**Objective:** Prove the failover policy works before trusting it on the road.

**Files:**
- Create/modify: `services/vexa-bot/core/src/services/transcription-client.test.ts` *(or nearest existing test file)*
- Modify: `services/transcription-service/tests/` only if service contract coverage needs to expand

**Test cases:**
- local success → no fallback call
- local 503 → fallback used
- local timeout → fallback used
- local network failure → fallback used
- fallback success returns same normalized result shape
- local recovery after cooldown → primary resumes

**Verification:**
- Run targeted TS tests for transcription client.
- Run existing transcription-service hot/smoke checks.

**Commit message:**
- `test: cover transcription failover routing`

---

## Task 7: End-to-end operator smoke test

**Objective:** Recreate the exact “kill local, still hear voice/transcription” workflow.

**Files:**
- No code required unless smoke docs are captured in README or runbook.

**Steps:**
1. Start local one-worker transcription stack.
2. Verify bot transcribes locally.
3. Stop local transcription worker intentionally.
4. Trigger a real transcription request.
5. Confirm fallback hits Modal and returns usable output.
6. Restart local worker.
7. Confirm client fails back to local.
8. Re-test Voxxy once GPU headroom is restored.

**Verification commands:**
- `docker stop transcription-worker-1`
- bot-side integration test or real meeting/audio replay
- `docker start transcription-worker-1`
- inspect logs from `vexa-bot`, local transcription service, and Modal app

**Commit message:**
- `docs: capture transcription modal failover smoke path`

---

## Recommended implementation order

1. Task 1
2. Task 2
3. Task 3
4. Task 4
5. Task 5
6. Task 6
7. Task 7

## Risks / gotchas

- Modal cold start may be noticeable on the first fallback request.
- Word-level timestamps must remain intact or Teams speaker attribution degrades.
- Local retry loops must not stall streaming audio for too long before trying fallback.
- If fallback uses a different token, config drift could make failover silently dead unless tests cover it.
- Avoid Nginx-level failover to Modal; cross-network fallback belongs at the client layer.

## Acceptance evidence to collect

- `docker compose ps` showing one local worker only
- `nvidia-smi` before/after VRAM comparison
- Modal deployment URL and successful `/health` response
- successful local transcript sample
- successful fallback transcript sample after local worker stop
- successful failback sample after local worker restart

## Suggested branch / PR framing

- Branch: `feat/transcription-modal-failover`
- PR title: `feat: add modal failover for transcription and drop second local gpu worker`
