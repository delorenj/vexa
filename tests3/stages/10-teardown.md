# Stage: teardown

| field | value |
|---|---|
| Actor | human, AI, or scripts |
| Objective | Clean up temporary local runtime state created for the task. |
| Inputs | running containers, temp files, scratch state, background jobs |
| Outputs | a tidier local environment |

## Steps

1. Stop or remove temporary runtime state if it is no longer useful.
2. Leave anything the user intentionally wants to keep running.
3. Return to `idle`.

## Exit

Temporary task-specific state is cleaned up, or intentionally left in place.

## May NOT

- Destroy environments or running services the user did not ask to remove.
- Treat cleanup as mandatory when there is nothing meaningful to clean.

## Next

`idle`

## AI operating context

You are in `teardown`. Be conservative. Cleanup is good; surprise cleanup is
not.
