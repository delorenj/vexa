# Stage: validate

| field | value |
|---|---|
| Actor | human, AI, or scripts |
| Objective | Build enough confidence that the change works as intended. |
| Inputs | current code, optional runtime, expected behavior |
| Outputs | test results, manual findings, and a go/no-go decision |

## Steps

1. Run the checks that fit the change: tests, lint, typecheck, smoke scripts,
   browser verification, or manual flows.
2. Compare actual behavior to the intended outcome.
3. If something fails or looks suspicious, move to `triage`.
4. If confidence is good enough, move to `ship` or optionally `human`.

## Exit

You know whether the change is ready to keep, or what still needs fixing.

## May NOT

- Keep rerunning the same failing check without learning anything.
- Inflate validation into a giant matrix when the task does not need it.

## Next

`triage`, `human`, or `ship`

## AI operating context

You are in `validate`. The point is confidence, not ceremony. Choose checks
proportional to the risk and say clearly what was and was not verified.
