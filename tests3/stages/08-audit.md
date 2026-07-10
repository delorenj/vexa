# Stage: audit

| field | value |
|---|---|
| Actor | human or AI |
| Objective | Do an extra pattern-hunting pass when ordinary validation is not enough. |
| Inputs | diff, risky code paths, validation notes |
| Outputs | a short findings list or a clean bill of health |

## Steps

1. Review the recent diff or the risky subsystem.
2. Look for issues that tests may miss, such as security footguns,
   over-complication, bad fallback behavior, or cleanup debt.
3. If you find something worth fixing now, return to `triage` or `develop`.
4. If not, continue with `human` or `ship`.

## Exit

You either found a concrete issue to address or decided the extra pass is clean.

## May NOT

- Turn a useful extra review into a mandatory gate for every small change.
- Pad the findings list with low-signal noise.

## Next

`triage`, `develop`, `human`, or `ship`

## AI operating context

You are in `audit`. This stage is optional. Use it when you want a more
skeptical pass over a risky change, not as default overhead.
