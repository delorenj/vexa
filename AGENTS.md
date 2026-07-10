# Codex — start here

This fork uses a **lightweight stage state machine**. The goal is not release
ceremony. The goal is to keep local work organized enough that you and the
assistant know whether you are planning, building, checking, or wrapping up.

## First action — every session

```bash
python3 tests3/lib/stage.py probe
```

This prints the current stage, legal next stages, and a one-line objective.
If `tests3/.current-stage` does not exist yet, the repo behaves as `idle`.

## How strict this is

This is a personal, single-user fork:

- no production rollout assumptions
- no mandatory human handoff
- no requirement to provision fresh infra for every change
- no requirement to create release packets for small fixes

The stage system is still real, but it is **advisory-first**. Use it to avoid
drift, not to create bureaucracy.

## Stage intent

Each stage has a short contract at `tests3/stages/NN-<name>.md`.

Use them like this:

- `idle` — nothing active yet
- `groom` — optional backlog or note-gathering
- `plan` — optional scoping for non-trivial work
- `develop` — edit code, docs, tests
- `provision` — optional local environment setup
- `deploy` — optional local runtime refresh
- `validate` — run tests, lint, smoke checks, and manual verification
- `triage` — explain what failed and choose the next fix
- `human` — deliberate self-review pause for risky changes
- `ship` — mark the work done enough to keep
- `teardown` — optional local cleanup

## Common situations

| user says | likely stage |
|---|---|
| "fix this" / "implement this" | `develop` |
| "let's think first" / "scope this" | `plan` |
| "run the tests" / "check it" | `validate` |
| "what failed?" | `triage` |
| "take one more look before we keep it" | `human` |
| "we're done here" | `ship` or `idle` |

## What to do on mismatch

If the current stage does not match the request:

1. Prefer a **safe direct transition** if one exists in `stage.py`.
2. If the transition is ambiguous or risky, explain the mismatch briefly and
   name the expected next stage.

Do not refuse routine local work just because the repo is not already in the
perfect stage. This fork is optimized for momentum.

## Human approval

You may not pretend the user approved something they did not approve. But on
this fork, the user is also the operator and reviewer, so "approval" is often
just an explicit statement in chat such as "looks good", "ship it", or
"implement the plan".

## If you're lost

Run:

```bash
python3 tests3/lib/stage.py probe
```

Then read:

```bash
tests3/stages/<current>.md
tests3/README.md
```
