# Stage: provision

| field | value |
|---|---|
| Actor | human, AI, or scripts |
| Objective | Prepare any local or disposable environment needed for validation. |
| Inputs | current code and runtime requirements |
| Outputs | environment ready for deploy or direct validation |

## Steps

1. Start or prepare the dependencies this change needs.
2. Record any setup details that will matter during validation.
3. Continue to `deploy` if the environment must be refreshed with current code.

## Exit

The environment exists and is ready to receive the current changes.

## May NOT

- Assume every task needs this stage.
- Turn one-off local setup into a fake production ritual.

## Next

`deploy` or `validate`

## AI operating context

You are in `provision`. Only use this stage when the task genuinely needs a
runtime environment. Most small repo changes can skip it.
