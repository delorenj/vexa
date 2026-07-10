# Stage: triage

| field | value |
|---|---|
| Actor | human or AI |
| Objective | Explain failures clearly enough that the next fix is obvious. |
| Inputs | failed checks, confusing behavior, validation notes |
| Outputs | likely cause, next fix target, and any temporary scope adjustment |

## Steps

1. State what failed.
2. State what you expected instead.
3. Identify the most likely root cause or uncertainty.
4. Choose the next fix and return to `develop`.

## Exit

There is a clear next implementation step.

## May NOT

- Hide uncertainty behind vague labels like "just flaky" without explanation.
- Stay in analysis forever when the next useful experiment is obvious.

## Next

`develop`

## AI operating context

You are in `triage`. Keep the write-up short and useful. The goal is not a
postmortem. The goal is to make the next edit sharper.
