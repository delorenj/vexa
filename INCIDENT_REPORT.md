# Taskforce Blackbird incident report

Status: local recovery and cutover completed on 2026-07-15. A real current
third-party meeting was not available, so that final external admission/media
gap is stated explicitly rather than represented as complete. This report is
grounded in live PostgreSQL, Redis, MinIO, Docker, systemd, service-log, and
direct-output evidence. The complete 20-meeting matrix is in
[`docs/incidents/blackbird-live-evidence.md`](docs/incidents/blackbird-live-evidence.md).

## Summary and user impact

Vexa frequently created apparently healthy containers and terminal meeting rows
without delivering live or final transcripts. In the reconstructed meetings
20-39 population, only meetings 24 and 25 produced final output. Eighteen of
twenty returned an empty transcript, including joined meetings with captured
speech and meetings labeled `completed` even though the bot never passed
admission.

This was not one failure. Independent faults occurred at bot creation, platform
admission, ASR availability, recording upload, transcript persistence, and
lifecycle reporting. Existing liveness checks mostly proved that processes were
running; they did not prove that audio traversed ASR, Redis, PostgreSQL, and the
user-facing transcript path.

## Incident population and failure classes

| Meetings | Platform(s) | Most defensible class | Final output before recovery |
|---|---|---|---|
| 20, 22, 26, 28-31, 38 | Teams, Zoom, Google Meet | admission timeout falsely recorded as completed | absent |
| 21 | Teams | join-stage error | absent |
| 23, 27 | Teams | joined; ASR fetch failures plus recording-storage HTTP 500 | absent |
| 24, 25 | Teams | positive controls: joined, recording durable, transcript durable/API-visible | present (203/123) |
| 32-36 | Google Meet | bot container create 404 while the dynamic bot image was absent | absent |
| 37 | Google Meet | manually stopped before a definitive admission outcome | absent |
| 39 | Teams | joined; ASR load balancer returned 502/504 with no live workers; recording upload failed | absent |

The live database contained 39 meetings, 32 sessions, and 681 transcript rows
before recovery. Meetings 26-39 formed a 14-attempt zero-output streak. The API
returned HTTP 200 with an empty segment list for zero-output meetings, which
made transport success easy to mistake for transcript success. Historical
WebSocket client receipt is not durably acknowledged and remains unknown.

## Root causes and contributing conditions

1. **ASR capacity could disappear behind green infrastructure.** Both GPU
   workers had been manually stopped with `unless-stopped`; the load balancer
   remained reachable while meeting 39 received 502/504 responses. Container
   and `/health` checks did not submit audio or verify the exact ASR contract.
2. **Meeting-api lost its MinIO network endpoint.** The live failure was
   reproduced as `minio` DNS failure from meeting-api. The bot retried a chunk
   three times and then discarded it after meeting-api returned HTTP 500. There
   was no durable write-ahead spool.
3. **The dynamic bot image was not guaranteed at boot.** Meetings 32-36 failed
   Docker creation before the bot image was rebuilt. Image existence was not a
   durable deployment precondition.
4. **Lifecycle semantics hid join failures.** Admission timeouts and other
   zero-output states could be finalized as `completed`, so status did not
   communicate whether the bot joined or produced output.
5. **Live ASR and recording durability were decoupled but recovery was not.**
   Recordings could survive an ASR outage, yet no durable deferred final-
   transcription job existed; conversely, storage failure destroyed the only
   recovery source after the bot discarded its local chunk.
6. **Redis lag hid pending user messages.** `collector_group` had lag zero but
   five entries had remained in its PEL for roughly 55 days. Reclaim inspected
   the legacy `idle` field while the installed redis-py returned
   `time_since_delivered`, and collector health did not initially fail on stale
   PEL entries.
7. **Deployment exposed a second collector no-loss defect.** The five archived
   messages carried authentic MeetingTokens whose HMAC signatures and immutable
   claims remained valid but whose expiry timestamps had elapsed while queued.
   The first fixed-reclaimer startup rejected them solely for expiry, returned
   an ACK-safe result, and removed them from the PEL without inserting rows.
   Their exact stream entries, private archive, and absent PostgreSQL state were
   preserved, so recovery remained possible. The original PEL replay was
   aborted, the defect was fixed, and the five rows were restored through a
   Redis-read-only, manifest-bound PostgreSQL transaction. The premature ACK
   event is not treated as a successful replay.

## Repairs

- Terminal callbacks now distinguish admission timeout, join failure, manual
  stop, and successful completion instead of reporting all as completed.
- The boot image guard verifies/rebuilds `vexaai/vexa-bot:latest`; the accepted
  production artifact is pinned to Node 20 in both builder and runtime stages.
- The output guard submits the repository WAV fixture through the real ASR load
  balancer, performs a MinIO byte round trip through meeting-api, sends a nonce
  through the real Redis consumer group, and fails on PEL, recording-spool,
  deferred-recovery, or quarantine backlog.
- The ASR client has bounded circuit breaking/backpressure and validates
  successful HTTP bodies instead of treating malformed HTTP 200 responses as
  output.
- Meeting-api durably writes every accepted recording chunk to the persistent
  recordings volume before object upload, uses canonical object keys, validates
  paths, performs blocking filesystem work off the event loop, and deletes a
  spool source only after object and metadata verification.
- Durable deferred transcription now retries recordings with explicit job
  state, bounded leases/backoff, idempotent segment IDs, and serialized live/
  deferred final writes.
- Redis persistence deletes or quarantines only exact serialized snapshots.
  Quarantine writes and discovery indexes precede source deletion, and both
  quarantine classes are health-visible.
- PEL health and stale reclaim use redis-py's current pending metadata and run
  continuously. Invalid queued authentication must fail closed rather than be
  acknowledged as a successful skip.
- Internal queued MeetingTokens now separate signature/immutable-claim
  validation from freshness: an authentic token that expired while durably
  queued remains processable, while an invalid signature or meeting mismatch
  remains pending. Freshness enforcement at external boundaries is unchanged.
- A manifest-bound recovery tool verifies archived/live identity, emits only
  safe counts and hashes, uses parameterized serializable PostgreSQL writes,
  and makes exact reruns idempotent.

## Preserved recovery evidence

The immutable source archive is:

`/home/delorenj/.local/state/vexa/blackbird-recovery/2026-07-15T1952-0400-pre-backfill`

The directory is mode 0700. `README.md`, `SHA256SUMS`, the meeting/session
exports, five-message Redis PEL archive, and 344-object MinIO manifest are mode
0600. All four source artifacts pass `SHA256SUMS`; later before/after evidence
files are intentionally outside that source manifest.

The live MinIO inventory still matches the archive exactly at 344 objects.
Those objects map only to meetings 3, 19, 24, and 25, which already have 71,
77, 203, and 123 transcript rows. No zero-output meeting has recoverable audio
bytes. Audio backfill is therefore limited to future durable recordings; no
historical audio was invented or deleted.

Meetings 23, 27, and 39 have no recording object. Their retained structured
Teams caption tails conservatively yield 9, 6, and 7 utterances. These are
partial tail recoveries, not complete meeting transcripts; meeting 39 also has
an explicitly capped caption record. The recovery utility preserves that
incompleteness in its private result.

## Deployment and recovery result

### Cutover timeline (America/New_York)

- 19:52: source rows, the five PEL messages, and the 344-object inventory were
  sealed in the private pre-backfill archive.
- 22:10: an intermediate meeting-api restart exposed the expired-token defect:
  five authentic messages were ACKed without PostgreSQL inserts. PostgreSQL
  remained at 681 and the PEL fell from five to zero; exact stream copies
  remained present.
- 22:52: after the no-loss fix and independent review, the deployed recovery
  tool verified 5/5 exact stream entries, 0/5 PEL entries, and 0/5 exact rows,
  then inserted all five rows in one serializable PostgreSQL transaction. It
  performed no Redis write or ACK.
- 22:53: the tool inserted the 9/6/7 conservative Teams caption tails for
  meetings 23/27/39. The exact rerun inserted zero and found all 22 present.
- 22:54: the tracked user-systemd output-health timer was enabled and its first
  run passed ASR, storage, collector, recovery, and overall output health.
- 23:04: the final meeting-api image was built and recreated; a post-restart
  guard run again passed all five statuses.

### Live artifact identities

- `vexaai/meeting-api:latest` and the running `vexa-meeting-api-1` use
  `sha256:c5b22aa75d25ed967f9ee0bea5227a4d27d4961b7657f25ba52bbe46a46b92e6`.
  The pre-cutover and intermediate rollback boundaries remain pinned locally;
  no image or volume was deleted.
- `vexaai/vexa-bot:latest` is
  `sha256:51b5c0227e7a741d4d42dd68c3d6662d9e9b03da063a62c44193df5ee71f7a7a`.
  Its runtime is Node `v20.20.2`, and Google Meet, Microsoft Teams, and Zoom
  platform bundles are all present.
- Both transcription workers are Docker-healthy and the load balancer is
  running. The direct repository WAV fixture returned HTTP 200 and satisfied
  the exact expected-text, positive-duration, and non-empty-segment contract.

### Exact five-message recovery proof

| Source message ID | Meeting | Archived source | Final stream | Final PostgreSQL row | Final PEL |
|---|---:|---|---|---|---|
| `1779287804541-0` | 8 | present | exact | exact | absent |
| `1779288035156-0` | 8 | present | exact | exact | absent |
| `1779288666734-0` | 8 | present | exact | exact | absent |
| `1779376009694-0` | 17 | present | exact | exact | absent |
| `1779376343797-0` | 17 | present | exact | exact | absent |

All five current signatures and immutable claims were valid; all five freshness
timestamps had expired while queued. The apply result was `inserted=5,
already_present=0`; the separately recorded rerun was `inserted=0,
already_present=5`. Meeting 8 rose from 123 to 126 rows, meeting 17 rose from
84 to 86, and the total rose from 681 to 686. Because the intermediate defect
had already removed the source IDs from the PEL, it was impossible to prove
"row before original ACK" after the fact. The recovery therefore did not issue
another ACK and did not claim that invariant had survived.

### Caption recovery and final accessibility

The manifest-bound caption transaction inserted 22 rows: meeting 23 received
9, meeting 27 received 6, and meeting 39 received 7. Its exact rerun was
`inserted=0, already_present=22`. The final PostgreSQL total is 708. Through the
public gateway, meetings 8, 17, 23, 27, and 39 return HTTP 200 with 126, 86, 9,
6, and 7 segments respectively. The 23/27/39 rows remain labeled as incomplete
tail-only recovery; meeting 39 includes known truncated evidence.

Private mode-0600 results are retained outside the immutable source archive at
`/home/delorenj/.local/state/vexa/blackbird-recovery/`:

- `blackbird-pel-apply-20260715.json` and
  `blackbird-pel-apply-rerun-20260715.json`;
- `blackbird-pel-audit-after-20260715.json`;
- `blackbird-caption-apply-20260715.json` and
  `blackbird-caption-apply-rerun-20260715.json`;
- `blackbird-caption-live-check-after-20260715.json`;
- `blackbird-final-pel-audit-20260715.json` and
  `blackbird-final-caption-audit-20260715.json`.

### Output health after cutover

- MinIO remains attached to `vexa-network` with alias `minio`; the live and
  archived inventories both contain 344 objects / 100,747,461 bytes and share
  key-list SHA256
  `8280f61a870c128373d69ec2c546d681ee1495bb9cc31e1d6e6450ff24b387ed`.
- Collector health is HTTP 200 with lag 0, PEL 0, and both Redis quarantine
  classes 0. The real nonce/TTL canary completed through `collector_group`.
- Recording-spool pending/failed/quarantined entries and pending bytes are all
  0. Deferred recovery pending/overdue/exhausted/permanent counts are all 0.
- `vexa-output-health.timer` is enabled, active, and waiting on its ten-minute
  interval. Its scheduled 23:14:18 run exited 0 at 23:14:20 with result
  `success`. After integration, the temporary team-worktree `ExecStart`
  override was removed; the effective unit now executes
  `/home/delorenj/code/vexa/scripts/vexa-output-health.py`, and that exact
  merged-root command exited 0 at 23:21:38.

## Validation and remaining limits

The final tree passed 373 complete non-live meeting-api tests with 10 intentional
skips, 22 output-health tests, and the Node-20 bot Dockerfile regression test.
Focused recovery passed 26/26; the collector/auth/reclaim focus passed 39/39.
Blackbird TypeScript behavior passed 7/7 ASR, 3/3 outage buffering, 6/6 Teams
fallback, and segment-publisher mapping; Zoom passed 18/18 under both the host
and Node 20. The deployed image parsed deterministic Google Meet, Zoom, and
Teams fixtures. Ruff checked all 23 changed Python files, Ruff format checked
the six new/formatter-owned files, `py_compile` checked all 23, targeted mypy
passed eight production/recovery modules, and `git diff --check` passed.

No real Google Meet, Zoom, or Microsoft Teams URL was supplied for this
cutover. Final validation therefore uses the strongest safe substitute: each
platform's deterministic join/caption behavior fixtures plus the deployed ASR,
storage, Redis collector, PostgreSQL, API, spool, deferred-recovery, quarantine,
and periodic-output path. This does not prove admission behavior against a
current live third-party meeting, and the report will not claim otherwise.
