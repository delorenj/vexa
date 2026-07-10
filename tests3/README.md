# Vexa personal workflow

This fork keeps the stage machine, but it no longer treats every change like a
production release. The original upstream model was built for multi-stage
deployment, shared infrastructure, formal review gates, and regression
tracking across public releases. That is not what this fork needs.

This fork is optimized for:

- one primary user
- local or ad hoc runtime checks
- quick iteration
- optional planning
- optional review pauses
- low-cost recovery when something breaks

The stage system still matters. It gives the repo a shared language for
"thinking", "building", "checking", and "wrapping up." It just should not
slow you down.

## Core idea

Keep exactly one source of truth for the current kind of work:

- `tests3/.current-stage` says where you are now
- `tests3/.state/stage-log.ndjson` shows how you got there
- `tests3/stages/*.md` define the intent of each stage

If there is no `tests3/.current-stage` file yet, treat the repo as `idle`.

## Recommended loop

Most work on this fork should look like this:

```text
idle -> plan -> develop -> validate -> ship -> idle
```

For tiny changes, planning is optional:

```text
idle -> develop -> validate -> ship -> idle
```

When validation fails:

```text
develop -> validate -> triage -> develop
```

When a change needs a real runtime environment:

```text
develop -> provision -> deploy -> validate
```

Those `provision` and `deploy` stages are optional lanes, not mandatory
ceremony.

## Stage summary

### `idle`

Nothing active. You can start a task from here directly.

Typical next stages:

- `groom` for backlog cleanup or idea capture
- `plan` for non-trivial work
- `develop` for straightforward implementation

### `groom`

Optional note-gathering. Use it when you want to cluster bugs, rough ideas, or
TODOs before choosing what to do next.

### `plan`

Lightweight scoping. For this fork, planning can be as small as a few bullets
in chat or a short note in `tests3/releases/<id>/scope.yaml`. Use it when the
change is large enough that decisions should be made once instead of rediscovered
mid-edit.

### `develop`

Edit code, docs, tests, or scripts. This is the default working stage.

Use focused checks here as needed. You do not need to wait for `validate` to
run a small unit test or local smoke command.

### `provision`

Optional setup stage for runtime dependencies. Examples:

- boot a local Docker stack
- create temp data
- start a service dependency
- prepare a disposable environment

Skip this stage entirely if you can validate from the current shell or local
processes.

### `deploy`

Optional refresh stage for the environment you plan to test. On this fork,
"deploy" usually means one of:

- rebuild and restart a local container
- refresh a local compose stack
- restart a process with current code

It does **not** imply public rollout.

### `validate`

Run the checks that create enough confidence for this change. Depending on the
task, that might be:

- unit or integration tests
- lint or typecheck
- a local browser pass
- a single manual smoke script
- a quick end-to-end run

This fork does not require an all-modes, all-environments matrix for every
change.

### `triage`

Used when validation fails or behavior is confusing. The point is to describe
what broke clearly enough that the next edit is obvious.

For solo work, triage can be short:

- what failed
- what you expected
- likely cause
- next fix

### `human`

Optional deliberate pause. On this fork, `human` is not a second approver. It
is a reminder to do a slower pass before keeping a risky change.

Good times to use it:

- auth changes
- data migrations
- destructive scripts
- cross-cutting refactors

### `ship`

Mark the work as done enough to keep. On a personal fork, that might mean:

- keep the branch
- commit locally
- merge to your working branch
- tag the point
- write a note that the task is complete

It does not require production deployment.

### `teardown`

Optional cleanup stage for temporary state such as containers, throwaway data,
or local background processes. If there is nothing to clean up, you can often
go straight back to `idle` after `ship`.

## Transition philosophy

The stage graph is intentionally permissive on this fork.

Principles:

1. Missing state should not block work.
2. Small tasks should be able to start at `develop`.
3. Planning is encouraged, not mandatory.
4. Validation is required for confidence, but the form of validation scales to
   the change.
5. Review is optional and self-directed.
6. Local runtime setup is an optional lane, not a universal prerequisite.

## What the assistant should do

The assistant should still begin with:

```bash
python3 tests3/lib/stage.py probe
```

Then it should behave like this:

1. Orient to the current stage.
2. If the requested work matches the stage, proceed.
3. If the stage is adjacent but wrong, prefer a safe transition over a hard
   refusal.
4. If the stage mismatch matters, explain it briefly and name the next stage.
5. Avoid turning the stage system into process theater.

## Practical defaults

When in doubt, use these defaults:

- small bug fix: `develop -> validate -> ship`
- larger feature: `plan -> develop -> validate -> human -> ship`
- weird failure: `validate -> triage -> develop`
- runtime-heavy work: `develop -> provision -> deploy -> validate`

## Notes on legacy upstream machinery

The repo still contains upstream-era scripts, checks, and release artifacts.
Some of them assume a stricter deployment-oriented workflow. On this fork:

- keep stage names stable for compatibility
- prefer lighter interpretations of those stages
- only use the heavy deployment path when the task truly needs it

If a script insists on old ceremony that does not make sense for local work,
consider that script a candidate for simplification rather than treating the
ceremony as sacred.
