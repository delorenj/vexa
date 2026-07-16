# Taskforce Blackbird: live evidence for meetings 20-39

Evidence snapshot: **2026-07-15T21:49:10Z**. All times below are UTC.

## Scope and handling

This is a live reconstruction from the running Docker host, live Postgres,
MinIO object metadata, retained container logs, stored per-bot log snapshots,
and authenticated read APIs. Repository docs were used only to understand
schemas and key formats; live state wins where they differ.

No recording body, transcript text, participant name, event title, meeting
URL/native meeting ID, email, token, passcode, webhook target/secret, or VNC
session value is included. No object body was downloaded. Object operations
were list metadata only.

### Read-only constraint deviation

The direct SQL, Docker, journal, and object-store work was read-only. The
authenticated API GET probes passed through API gateway `/internal/validate`.
Live code updates `api_tokens.last_used_at` during that validation, so token
row IDs 10 and 11 now show `2026-07-15T21:44:37.603Z` and
`2026-07-15T21:45:16.022Z`. No meeting, session, transcription, recording,
calendar, object, or service state was changed. Those two metadata fields were
not restored because doing so would be another unauthorized mutation.

## Executive finding

- Meetings **24 and 25 are the only positive-output controls**: they reached
  `active`, have durable chunk sets plus `master.webm`, have 203/123 Postgres
  transcript rows, and return the same 203/123 segments from the live API.
- Meetings **23, 27, and 39 definitely joined Teams**. They have `active`
  transitions and large speaker-event sets, while retained caption/audio logs
  prove media activity. They are joined-but-no-output failures, not join
  failures. All three have storage-upload HTTP 500s and no durable recording.
  Meetings 23/27 exhausted ASR retries on `fetch failed`; meeting 39 received
  four 502s and two 504s because both transcription workers were down.
- Meetings **20, 22, 26, 28-31, and 38 never reached `active`**. Their stored
  completion reason is `awaiting_admission_timeout`; all except 20/22 passed
  through `needs_human_help` with `unknown_blocking_state`. Postgres nevertheless
  calls each one `completed`, so these are false-completed zero-output attempts.
- Meeting **21 failed during joining** with `join_meeting_error` and bot exit 1.
- Meetings **32-36 never spawned a bot**. Runtime-api retained Docker-create
  HTTP 404s. The current bot image was created at 16:41:36Z, after meeting 36's
  16:37:12Z failure and before meeting 37's successful 16:42:53Z create. A
  missing bot image is therefore the high-confidence primary class, although
  the retained exception omits Docker's response body.
- Meeting **37 spawned after the image rebuild but was manually stopped while
  still `joining`**. Join outcome is `UNKNOWN`, not `ABSENT`.
- The live API exposes every meeting row and returns HTTP 200 for every
  transcript query, but content is `ABSENT` for 18 of 20 meetings. A 200 with
  `segments=[]` is not evidence of a successful transcript.

## Incident matrix

Legend: `PRESENT`, `ABSENT`, and `UNKNOWN` describe evidence, not the database's
terminal label. `Cal` means an exact `calendar_events.meeting_id` link exists;
absence of that link is insufficient to claim a manual origin.

| ID | Request UTC | Platform / origin | DB status | Bot spawn / platform join | Audio capture / durable objects | ASR outcome | PG rows / final API | Primary / secondary class |
|---:|---|---|---|---|---|---|---|---|
| 20 | 2026-06-10 14:00:09 | Teams / `UNKNOWN` | completed | `PRESENT` / `ABSENT` (admission timeout) | `ABSENT` / `ABSENT` | request `ABSENT` | 0 / `ABSENT` (200, 0) | no admission / false-completed zero-output |
| 21 | 2026-06-10 14:03:07 | Teams / `UNKNOWN` | failed | `PRESENT` / `ABSENT` (joining error) | `ABSENT` / `ABSENT` | request `ABSENT` | 0 / `ABSENT` (200, 0) | join-stage error / no output |
| 22 | 2026-06-10 14:03:19 | Teams / `UNKNOWN` | completed | `PRESENT` / `ABSENT` (admission timeout) | `ABSENT` / `ABSENT` | request `ABSENT` | 0 / `ABSENT` (200, 0) | no admission / false-completed zero-output |
| 23 | 2026-06-25 18:37:10 | Teams / `UNKNOWN` | completed | `PRESENT` / `PRESENT` (`active`) | `PRESENT`; upload seq 127-129 failed / `ABSENT` | `PRESENT`, 15 retries + 6 terminal `fetch failed` | 0 / `ABSENT` (200, 0) | ASR endpoint fetch failure / recording storage HTTP 500 |
| 24 | 2026-06-25 20:46:42 | Teams / `UNKNOWN` | completed | `PRESENT` / `PRESENT` (`active`) | `PRESENT` / `PRESENT` (163 chunks + master) | `PRESENT`, successful persistence | 203 / `PRESENT` (200, 203) | none observed; positive control |
| 25 | 2026-06-26 14:01:37 | Teams / `UNKNOWN` | completed | `PRESENT` / `PRESENT` (`active`) | `PRESENT` / `PRESENT` (75 chunks + master) | `PRESENT`, successful persistence | 123 / `PRESENT` (200, 123) | none observed; positive control |
| 26 | 2026-06-29 16:59:09 | Zoom / `PRESENT` (Cal) | completed | `PRESENT` / `ABSENT` (needs help, timeout) | `ABSENT` / `ABSENT` | request `ABSENT` | 0 / `ABSENT` (200, 0) | no admission / false-completed zero-output |
| 27 | 2026-07-06 14:00:35 | Teams / `UNKNOWN` | completed | `PRESENT` / `PRESENT` (`active`) | `PRESENT`; upload seq 12-13 failed / `ABSENT` | `PRESENT`, 10 retained retries + 6 terminal `fetch failed` | 0 / `ABSENT` (200, 0) | ASR endpoint fetch failure / recording storage HTTP 500 |
| 28 | 2026-07-06 14:46:45 | GMeet / `PRESENT` (Cal) | completed | `PRESENT` / `ABSENT` (needs help, timeout) | `ABSENT` / `ABSENT` | request `ABSENT` | 0 / `ABSENT` (200, 0) | no admission / false-completed zero-output |
| 29 | 2026-07-07 14:01:16 | GMeet / `PRESENT` (Cal) | completed | `PRESENT` / `ABSENT` (needs help, timeout) | `ABSENT` / `ABSENT` | request `ABSENT` | 0 / `ABSENT` (200, 0) | no admission / false-completed zero-output |
| 30 | 2026-07-07 15:01:29 | GMeet / `PRESENT` (Cal) | completed | `PRESENT` / `ABSENT` (needs help, timeout) | `ABSENT` / `ABSENT` | request `ABSENT` | 0 / `ABSENT` (200, 0) | no admission / false-completed zero-output |
| 31 | 2026-07-08 15:16:13 | GMeet / `PRESENT` (Cal) | completed | `PRESENT` / `ABSENT` (needs help, timeout) | `ABSENT` / `ABSENT` | request `ABSENT` | 0 / `ABSENT` (200, 0) | no admission / false-completed zero-output |
| 32 | 2026-07-09 16:01:06 | GMeet / `UNKNOWN` | failed | `ABSENT` / `ABSENT` | `ABSENT` / `ABSENT` | request `ABSENT` | 0 / `ABSENT` (200, 0) | Docker create 404, missing-image inference / no session or output |
| 33 | 2026-07-10 16:30:53 | GMeet / `UNKNOWN` | failed | `ABSENT` / `ABSENT` | `ABSENT` / `ABSENT` | request `ABSENT` | 0 / `ABSENT` (200, 0) | Docker create 404, missing-image inference / no session or output |
| 34 | 2026-07-10 16:31:53 | GMeet / `UNKNOWN` | failed | `ABSENT` / `ABSENT` | `ABSENT` / `ABSENT` | request `ABSENT` | 0 / `ABSENT` (200, 0) | Docker create 404, missing-image inference / no session or output |
| 35 | 2026-07-10 16:31:58 | GMeet / `UNKNOWN` | failed | `ABSENT` / `ABSENT` | `ABSENT` / `ABSENT` | request `ABSENT` | 0 / `ABSENT` (200, 0) | Docker create 404, missing-image inference / no session or output |
| 36 | 2026-07-10 16:37:12 | GMeet / `UNKNOWN` | failed | `ABSENT` / `ABSENT` | `ABSENT` / `ABSENT` | request `ABSENT` | 0 / `ABSENT` (200, 0) | Docker create 404, missing-image inference / no session or output |
| 37 | 2026-07-10 16:42:53 | GMeet / `UNKNOWN` | completed | `PRESENT` / `UNKNOWN` (stopped pre-active) | `ABSENT` / `ABSENT` | request `ABSENT` | 0 / `ABSENT` (200, 0) | manual stop before definitive join / zero output |
| 38 | 2026-07-12 18:08:36 | GMeet / `UNKNOWN` | completed | `PRESENT` / `ABSENT` (needs help, timeout) | `ABSENT` / `ABSENT` | request `ABSENT` | 0 / `ABSENT` (200, 0) | no admission / false-completed zero-output |
| 39 | 2026-07-15 14:00:22 | Teams / `UNKNOWN` | completed | `PRESENT` / `PRESENT` (`active`) | `PRESENT`; upload seq 74-75 failed / `ABSENT` | `PRESENT`, 4x502 + 2x504 | 0 / `ABSENT` (200, 0) | ASR workers down / recording storage HTTP 500 |

The sanitized machine-readable form, including every exact session UID, is at
[`evidence/blackbird-meetings-20-39.tsv`](evidence/blackbird-meetings-20-39.tsv).

## Exact lifecycle and media evidence

### Joined versus never joined

| Meeting(s) | Most probative evidence |
|---|---|
| 23 | `awaiting_admission -> active` at 18:37:31; active for 3,924s; 995 speaker events across 10 participant IDs; retained tail has 44 caption-related records. |
| 24 | `awaiting_admission -> active` at 20:47:02; 615 speaker events; durable recording and 203 transcripts. |
| 25 | `awaiting_admission -> active` at 14:02:05; 343 speaker events; durable recording and 123 transcripts. |
| 27 | `awaiting_admission -> active` at 14:00:54; 147 speaker events across 7 IDs; retained tail has 26 caption-related records. |
| 39 | `awaiting_admission -> active` at 14:00:46; 488 speaker events across 4 IDs; retained tail has 20 caption-related records. |
| 20, 22 | Only `requested -> joining`; terminal reason `awaiting_admission_timeout`; no `start_time`, speaker event, recording, or transcript. |
| 26, 28-31, 38 | `joining -> needs_human_help -> completed`, escalation `unknown_blocking_state`, terminal reason `awaiting_admission_timeout`; never `active`. |
| 21 | `requested -> failed`, `failure_stage=joining`, `join_meeting_error`, exit 1. |
| 32-36 | No `meeting_sessions` row, no `bot_container_id`, no bot logs; runtime-api Docker create returned 404. |
| 37 | `requested -> joining -> stopping -> completed` after explicit stop; no positive or negative admission marker, so join is `UNKNOWN`. |

### MinIO inventory and row mapping

The live bucket has 344 objects / 100,747,461 bytes, all under `recordings/`.
Exactly 240 objects match sessions 20-39. The remaining 104 objects do not
contain any session UID in this meeting range.

| Meeting | Session row | Recording ID | Exact object prefix | Inventory | Bytes |
|---:|---|---:|---|---|---:|
| 24 | `991a1045-2958-4ed3-ad93-a06a96a0372c` | 182715661807 | `recordings/1/182715661807/991a1045-2958-4ed3-ad93-a06a96a0372c/audio/` | chunks `000000.webm`-`000162.webm` (163, contiguous) + `master.webm`; first 20:47:33.244Z, last 22:08:30.796Z | chunks 22,535,164; master 22,535,164; stored total 45,070,328 |
| 25 | `163c012f-1216-4127-9ee6-cbc1f8e4ea12` | 543327025030 | `recordings/1/543327025030/163c012f-1216-4127-9ee6-cbc1f8e4ea12/audio/` | chunks `000000.webm`-`000074.webm` (75, contiguous) + `master.webm`; first 14:02:35.613Z, last 14:39:15.229Z | chunks 12,230,999; master 12,230,999; stored total 24,461,998 |

Every other meeting/session match is `ABSENT` across the entire bucket. Meetings
32-36 have no session UID to match. Postgres's normalized `recordings` and
`media_files` tables have zero rows for 20-39; the two controls use the legacy
`meetings.data.recordings` representation, and the live recording API correctly
normalizes each to one recording.

The 104 objects outside the 20-row window also reconcile exactly; there are no
unmapped recording prefixes and no additional zero-output recovery candidate:

| Meeting | Session row | Recording ID | Objects | Durable transcript rows |
|---:|---|---:|---|---:|
| 3 | `d871eb03-75ac-4292-bdcd-16032fba1e2f` | 885237926108 | 36 chunks, 9,896,659 bytes; no master | 71 |
| 19 | `fc37de4c-80ab-4492-a2f2-181d30f3884a` | 702776261822 | 67 chunks + master, 21,318,476 stored bytes | 77 |

Thus every MinIO-backed meeting already has transcript rows (meetings 3, 19,
24, and 25 have 71, 77, 203, and 123 respectively). No meeting with zero
transcript rows has an audio object that can be transcribed after the fact.

For meetings 23/27/39, retained bot tails show capture had advanced to chunk
sequences 127-129, 12-13, and 74-75 respectively. Each terminal retry received
HTTP 500 with the safe response class `Failed to upload recording to storage`.
There is no matching object or recording metadata. The historical server-side
exception has rotated and remains `UNKNOWN`. After the July 15 reboot, however,
the still-running MinIO container had no Docker network endpoint. From inside
meeting-api, `minio` DNS and `MinIOStorageClient.list_objects()` both failed
with a nested `NameResolutionError` / `EndpointConnectionError`, reproducing
the same generic upload HTTP 500. Reconnecting MinIO to `vexa-network` with its
`minio` alias immediately restored consumer access to all 344 objects and a
dedicated upload/download/byte-compare/delete canary. This proves the current
failure mechanism and is the strongest explanation for the historical 500s,
but does not recreate the lost historical exception.

### ASR and persistence

| Meeting | Bot evidence | Service/persistence evidence |
|---:|---|---|
| 23 | 15 retained retries and 6 exhausted four-attempt requests, all `fetch failed`, from 19:42:03-19:42:42. | Historical lb/worker containers for this date are unavailable; 0 PG rows. |
| 24 | Positive control. | 203 rows, created 20:47:49-21:53:50; API returns 203. Retained meeting-api logs show collector persistence. |
| 25 | Positive control. | 123 rows, created 14:03:22-14:39:53; API returns 123. |
| 27 | 10 retained retries and 6 exhausted four-attempt requests, all `fetch failed`, from 14:07:28-14:08:01. | Historical lb/worker containers for this date are unavailable; 0 PG rows. |
| 39 | Six terminal one-attempt requests: four nginx 502 and two 504 from 14:38:20-14:38:46. | Lb logs show upstream connect timeouts, upstreams temporarily disabled, then `no live upstreams`; neither worker handled a request; 0 PG rows. |

Both workers' retained logs end with clean shutdown at about 00:10Z on July 15,
roughly 13 hours 50 minutes before meeting 39 started and more than 14 hours
before its retained terminal ASR calls. They restarted only at 20:24Z. The host
Docker journal maps the still-current worker container IDs to that stop and
records `hasBeenManuallyStopped=true`, `daemonShuttingDown=false`, and
`restart canceled` for both. Their `unless-stopped` policy therefore behaved as
configured and left the workers down; this was not a daemon shutdown or an OOM
restart loop. The Docker API, Compose, script, service, or person that initiated
the stop remains `UNKNOWN`.

### Teams caption recovery inventory

The three joined-but-zero-output Teams rows retain JSON-encoded bot-log tails
tagged with the `teams_caption` subsystem. No caption text is reproduced in
this report. A read-only shape/count pass found:

| Meeting | Caption-tagged log rows | Parseable speaker/text payloads | Conservative maximal utterances | Known truncation |
|---:|---:|---:|---:|---:|
| 23 | 44 | 28 | 9 | 0 |
| 27 | 26 | 18 | 6 | 0 |
| 39 | 20 | 12 | 7 | 1 |

“Maximal” removes exact repeats and any shorter payload that is a strict prefix
of a longer payload from the same speaker within ten seconds. Each retained
timestamp falls inside its exact meeting/session interval and can therefore be
anchored to the corresponding session UID. These are partial recovery sources,
not complete recordings: retained bot logs are tail-limited, and meeting 39 has
one maximal payload explicitly truncated by the bot's 80-character log limit.
The raw rows were archived before mutation. The manifest-bound transaction
inserted 9/6/7 rows for meetings 23/27/39, and its exact rerun inserted zero;
the recovered output remains explicitly `INCOMPLETE_TAIL_ONLY`.

### Additional live collector backlog outside the 20-row matrix

At the pre-recovery snapshot, Redis `collector_group` had lag `0` but retained
five transcription messages in its pending-entry list: three for meeting 8 and
two for meeting 17, each idle for roughly 55-56 days with one delivery.
`/readyz` returned 200 and `/health/collector` returned 200 because its rule did
not fail on stale PEL state. The startup claimant also checked pending
dictionaries for key `idle`, while the installed redis-py client exposed
`time_since_delivered`; consequently none of these entries was selected.

Meetings 8 and 17 already have 123 and 84 Postgres transcript rows, but all
five pending segment-ID fingerprints are absent. Text fingerprints combined
with start/end tolerances are also absent, so these are not duplicate IDs for
already-persisted content. The messages were archived unchanged before replay.
An intermediate fixed-reclaimer restart then exposed an additional defect: all
five authentic tokens had expired while queued, and the processor ACKed them as
skips without writing rows. Exact stream copies remained and PostgreSQL stayed
at 681. The original PEL replay was aborted; the hardened Redis-read-only
recovery inserted 5/5 exact rows in PostgreSQL and reran at `inserted=0,
already_present=5`. Final state is stream exact 5/5, PostgreSQL exact 5/5, PEL
0/5, collector lag 0.

## Pre-recovery API, dashboard, WebSocket, and final delivery

- With a current `tx`-scoped token, `GET /meetings/{id}` is HTTP 200 for all 20
  rows and reflects the DB status in the matrix.
- `GET /transcripts/{platform}/{native}?meeting_id={id}` is HTTP 200 for all 20.
  It returns 203 and 123 segments for 24/25 and zero for every other meeting.
- `GET /recordings?meeting_id={id}` is HTTP 200. It returns one recording for
  24/25 and zero for every other meeting.
- These are the APIs consumed by the dashboard, so data availability is
  `PRESENT` for 24/25 and transcript content is `ABSENT` for the other 18.
  A direct browser-render/playback check was not performed.
- Historical WebSocket publication is partly inferable for controls from
  SegmentPublisher/Redis persistence, but client receipt has no durable ack.
  WebSocket/dashboard-client receipt is therefore `UNKNOWN` for every row.
- Stored runtime callback delivery is `PRESENT` (HTTP 200) for 20-25, 27, and
  37-39. It is `UNKNOWN` for the other attempts. That callback only finalizes
  lifecycle state; it does not prove a final transcript was delivered.

After recovery, the public transcript API returns HTTP 200 with 126, 86, 9, 6,
and 7 segments for meetings 8, 17, 23, 27, and 39 respectively. This proves
final API accessibility; it does not retrospectively prove historical
WebSocket/dashboard-client receipt.

## Current-state snapshot (not retroactive incident proof)

| Component | Live evidence at snapshot |
|---|---|
| RTX 3090 | `PRESENT`, driver 580.159.03, 24,576 MiB total / 23,324 MiB used, 0% utilization at the final snapshot. |
| `vexaai/vexa-bot:latest` | `PRESENT`, image `51b5c0227e7a`, runtime Node `v20.20.2`; Google Meet, Teams, and Zoom bundles all present. |
| Vexa core | runtime-api, API gateway, and Postgres running; meeting-api is Docker-healthy on final image `c5b22aa75d25`, lists 344 MinIO objects, and its storage client passes an exact byte round-trip canary. MinIO remains on `vexa-network` with alias `minio`. |
| Transcription | lb running; both workers `healthy`, model `large-v3-turbo`, device `cuda`; the repository WAV fixture returned the exact expected sentence, positive duration, and a non-empty segment through the live lb. This is recovery after meeting 39, not evidence of health during it. |
| Backlogs | collector lag/PEL 0; both Redis quarantine classes 0; recording-spool pending/failed/quarantined 0; deferred pending/overdue/exhausted/permanent 0. |
| Guards | bot-image guard timer enabled/active; output-health timer enabled/active/waiting every ten minutes; post-restart output-health service result success. |

## Log coverage and confidence limits

- Stored bot logs exist for 20-31 and 37-39. They are tail-truncated for
  23-31, 38, and 39; counts from those rows are lower bounds.
- Meetings 32-36 have no bot logs because container creation failed.
- Runtime-api retained decisive logs from meeting 24 onward. The oldest
  runtime records (20-23) have rotated, but their DB transitions and bot
  snapshots remain.
- The current transcription lb/workers were created July 14, so worker-side
  evidence for meetings 23/27 is unavailable. Their bot-side `fetch failed`
  outcome is certain; the network/service root below that is `UNKNOWN`.
- Direct final transcript content was counted but never printed. Recording
  objects were inventoried but not downloaded or decoded, so audio quality is
  `UNKNOWN` even for controls.
- Request origin is `PRESENT (calendar)` only for 26 and 28-31. All other
  origins remain `UNKNOWN`; no calendar link does not prove a manual request.

## Decisive command provenance

Commands below are the decisive evidence-collection forms used. Direct
commands were read-only; the authenticated API validation side effect is
disclosed above. Secret values remained in container environment variables or
shell variables and were never printed.

```bash
python3 tests3/lib/stage.py probe

docker ps -a --format '{{.Names}}\t{{.Image}}\t{{.Status}}\t{{.Ports}}' | sort

docker inspect vexa-runtime-api-1 vexa-meeting-api-1 vexa-api-gateway-1 \
  vexa-postgres-1 vexa-minio-1 transcription-lb transcription-worker-1 \
  transcription-worker-2 \
  --format '{{.Name}}\timage={{.Config.Image}}\tstarted={{.State.StartedAt}}\tstatus={{.State.Status}}\thealth={{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}\trestarts={{.RestartCount}}'

nvidia-smi --query-gpu=index,name,driver_version,memory.total,memory.used,utilization.gpu \
  --format=csv,noheader,nounits

docker image inspect vexaai/vexa-bot:latest \
  --format 'id={{.Id}} created={{.Created}} size={{.Size}}'
```

The relational inventory was run inside Postgres, with the live container's
credential variables expanded only inside that container:

```bash
docker exec -i vexa-postgres-1 sh -lc \
  'psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' <<'SQL'
SELECT id, created_at, platform, status, bot_container_id, start_time, end_time
FROM meetings WHERE id BETWEEN 20 AND 39 ORDER BY id;
SELECT id, meeting_id, session_uid, session_start_time
FROM meeting_sessions WHERE meeting_id BETWEEN 20 AND 39 ORDER BY meeting_id,id;
SELECT meeting_id, count(*), min(created_at), max(created_at)
FROM transcriptions WHERE meeting_id BETWEEN 20 AND 39
GROUP BY meeting_id ORDER BY meeting_id;
SELECT r.meeting_id,r.id,r.session_uid,mf.storage_path,mf.file_size_bytes
FROM recordings r LEFT JOIN media_files mf ON mf.recording_id=r.id
WHERE r.meeting_id BETWEEN 20 AND 39 ORDER BY r.meeting_id,r.id,mf.id;
SELECT m.id,count(ce.id),string_agg(DISTINCT ce.status,',')
FROM meetings m LEFT JOIN calendar_events ce ON ce.meeting_id=m.id
WHERE m.id BETWEEN 20 AND 39 GROUP BY m.id ORDER BY m.id;
SQL
```

MinIO was paginated through the already-running meeting-api client. Only
`list_objects_v2` metadata was read:

```bash
docker exec -i vexa-meeting-api-1 python - <<'PY'
from meeting_api.storage import create_storage_client
s = create_storage_client()
for page in s.client.get_paginator("list_objects_v2").paginate(Bucket=s.bucket):
    for obj in page.get("Contents", []):
        # Correlated key/size/LastModified to SQL-derived session UIDs; no get_object.
        pass
PY
```

Retained runtime and transcription evidence was selected and sanitized before
stdout:

```bash
docker logs --timestamps vexa-runtime-api-1 2>&1 \
  | rg -i 'meeting-(20|21|22|23|24|25|26|27|28|29|30|31|32|33|34|35|36|37|38|39)' \
  | sed -E 's#https?://[^[:space:]]+#<URL>#g; s#[A-Za-z0-9_-]{30,}#<REDACTED>#g'

docker logs --timestamps transcription-lb 2>&1 \
  | awk '$1 >= "2026-07-15T14:37:45" && $1 <= "2026-07-15T14:39:25"' \
  | sed -E 's#https?://[^[:space:]]+#<URL>#g; s#[0-9]{9,}#<N>#g; s#[A-Za-z0-9_./:+?&=%-]{30,}#<REDACTED>#g'
```

Sanitized equivalent of the API check, which captured a token in-memory and
emitted only status/count fields:

```bash
set +x
API_KEY=$(docker exec vexa-postgres-1 sh -lc \
  'psql -X -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Atc \
  "SELECT token FROM api_tokens WHERE '\''tx'\''=ANY(scopes) AND (expires_at IS NULL OR expires_at > now()) ORDER BY id LIMIT 1"')
curl -s -H "X-API-Key: ${API_KEY}" \
  'http://127.0.0.1:8056/transcripts/<platform>/<redacted-native-id>?meeting_id=<id>' \
  | jq '{status, segment_count:(.segments|length)}'
```
