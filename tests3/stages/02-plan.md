# Stage: plan

| field | value |
|---|---|
| Actor | human or AI |
| Objective | Make the next implementation pass decision-complete enough to execute. |
| Inputs | chosen task, existing code, constraints |
| Outputs | a compact plan, scope note, or agreed implementation shape |

## Steps

1. Define the goal and success criteria.
2. Identify the main files, interfaces, and risks.
3. Decide what is in scope for this pass and what is not.
4. Transition to `develop` when the next coding step is obvious.

## Exit

The implementer can proceed without needing to rediscover major decisions.

## May NOT

- Demand formal approval files for routine local work.
- Expand planning longer than the change justifies.

## Next

`develop`

## AI operating context

You are in `plan`. Your job is to reduce ambiguity, not create paperwork.
For a small change, a few crisp bullets are enough. For a larger change, be
more explicit.
