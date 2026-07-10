# Stage: develop

| field | value |
|---|---|
| Actor | human with AI assist |
| Objective | Implement the change in code, docs, tests, or scripts. |
| Inputs | task intent, plan notes if present, current codebase |
| Outputs | working edits and any supporting tests or docs |

## Steps

1. Make the smallest coherent set of edits that solves the task.
2. Update tests or docs when the behavior change warrants it.
3. Run focused checks while you work when they help you iterate faster.
4. Move to `validate` when you are ready to confirm the result.

## Exit

The intended behavior is implemented and ready for explicit verification.

## May NOT

- Hide uncertainty behind broad refactors unrelated to the task.
- Skip validation for changes with real behavioral impact.
- Add fallback behavior casually when it obscures the true failure mode.

## Next

`validate`, or `provision` if runtime setup is needed first

## AI operating context

You are in `develop`. This is the default execution stage. Edit the code,
keep changes scoped, and use local judgment about how much test coverage the
change needs.
