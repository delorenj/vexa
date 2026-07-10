# Personal release flow

This fork keeps two practical loops:

## Fast loop

Use this for most local work:

```text
develop -> validate -> ship
```

If validation fails:

```text
develop -> validate -> triage -> develop
```

## Planned loop

Use this when the task is large or architectural:

```text
idle -> plan -> develop -> validate -> human -> ship -> idle
```

## Runtime loop

Use this only when local runtime setup matters:

```text
develop -> provision -> deploy -> validate
```

## Rule of thumb

- Prefer the smallest loop that preserves confidence.
- Skip deployment-oriented stages when local checks are enough.
- Use `human` only when a slower second look is worth it.
