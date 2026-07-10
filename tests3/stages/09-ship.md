# Stage: ship

| field | value |
|---|---|
| Actor | human or AI |
| Objective | Mark the task as complete enough to keep on this fork. |
| Inputs | validated change and optional review decision |
| Outputs | saved work: commit, merge, tag, or explicit done state |

## Steps

1. Keep the work in whatever form makes sense: commit, merge, or leave staged
   for later if that is the user's preference.
2. Record any brief note worth keeping.
3. Return to `idle`, optionally via `teardown`.

## Exit

The change is retained intentionally and the task is considered complete.

## May NOT

- Pretend "ship" means production rollout unless the task explicitly says so.
- Force a merge or cleanup pattern the user did not ask for.

## Next

`teardown` or `idle`

## AI operating context

You are in `ship`. On this fork, ship means "done enough to keep." Match the
user's actual workflow instead of assuming a release train.
