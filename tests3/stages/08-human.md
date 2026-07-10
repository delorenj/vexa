# Stage: human

| field | value |
|---|---|
| Actor | the repo owner, optionally with AI prep |
| Objective | Pause for deliberate self-review before keeping a risky change. |
| Inputs | implemented change and validation results |
| Outputs | explicit keep/fix decision |

## Steps

1. Read the change summary and validation notes.
2. Do any slower review you want: code skim, UX pass, auth sanity check,
   destructive-path review, or "sleep on it" pause.
3. Decide whether to `ship` or go back to `triage` / `develop`.

## Exit

You have consciously decided whether the change is good enough to keep.

## May NOT

- Pretend this is a separate mandatory approver on a solo fork.
- Use this stage for routine low-risk edits unless you want the pause.

## Next

`ship`, `triage`, or `develop`

## AI operating context

You are in `human`. Help prepare a clear review pass, but remember the user is
the reviewer. This stage is optional and most valuable for high-risk work.
