# Stage: deploy

| field | value |
|---|---|
| Actor | human, AI, or scripts |
| Objective | Refresh the environment you plan to validate against. |
| Inputs | current code and a prepared environment |
| Outputs | running code that matches the current working tree or build |

## Steps

1. Rebuild, restart, or reload the local runtime as needed.
2. Confirm you are testing the current version, not stale code.
3. Move to `validate`.

## Exit

The environment is running the code you intend to check.

## May NOT

- Treat this as a public rollout by default.
- Require this stage when direct local validation is enough.

## Next

`validate`

## AI operating context

You are in `deploy`. On this fork, deploy usually means a local restart or
compose refresh. Keep it practical.
