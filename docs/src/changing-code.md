# Changing workflow code

*Not released yet: planned for 0.3.*

You deploy a new version of a workflow while some of its runs are unfinished.
What happens to them?

belaydb continues a run by calling the workflow function again from the top.
Finished steps return their saved results. So the new code must call the same
steps as the old code, up to the point where the run was interrupted. If it
doesn't, the run fails with a `DivergenceError`, because a saved result would
go to the wrong step.

## What you can change freely

- **The code inside a step.** Only its name, its arguments and its place in the
  order are checked.
- **Any workflow of which no run is unfinished.** Failed runs count as
  unfinished if you still want to retry them.

## Everything else: `patched`

Adding, removing, renaming or reordering steps (also sleeps, messages and child
workflows) needs a switch. Give the change a name, and keep the old code:

```python
@app.workflow()
def order(order_id: str) -> str:
    items = load(order_id)
    if belaydb.patched("new-tax-api"):
        tax = tax_v2(items)
    else:
        tax = tax_v1(items)
    return ship(order_id, tax)
```

- A run that had already come past this point with the old code gets `False`
  and finishes the way it began.
- Every other run gets `True`: new ones, and old ones that hadn't come so far.

A run gets the same answer every time it is asked at the same place, also after
a crash (guarantee [G15](guarantees.md)). `patched` is not a step. It doesn't
move the steps after it, so their idempotency keys stay the same.

In an async workflow it is `if await belaydb.patched_async("new-tax-api"):`. In
TypeScript it is `if (await patched("new-tax-api"))`. **Don't forget the
`await`**: Python raises a `TypeError` without it, and TypeScript's compiler
reports an error. Plain JavaScript would silently always take the new code.

## Deploying

1. **Stop all old workers, then start the new ones.** An old worker that gets a
   run of the new code doesn't know its steps, and the run fails. If that
   happened, `retry` it once only new workers run.
2. **Keep the old code until the last run that needs it is over.** Those are
   runs created before you deployed. `belaydb list app.db --state ready` shows
   them, and so do the states `running`, `sleeping` and `waiting`; think of
   failed ones that you may want to retry.
3. **Then delete the `if` and the old code.** No version in between is needed.
   `belaydb show app.db RUN` lists the changes that a run has taken.

## Details that matter

- **The answer belongs to the place, not to the run.** In a loop, a run can get
  `False` in its first rounds and `True` in the later ones. If you want one
  answer for the whole run, ask once at the top and keep it in a variable.
- **Use a new name for each change.** Two changes with one name at the same
  place get one answer.
- **A failed run that you retry keeps the old code at the step that failed.**
  That step may have had an effect, so the run calls it again, with the same
  idempotency key. To repair such a run, change the code inside the step.
- **What belaydb can't know:** if the process died *inside* a step and nothing
  had been saved there, the run looks as if it hadn't come to that step. It then
  takes the new code, although the old step may have had an effect. The first
  step of the new code gets the same idempotency key as the interrupted one, so
  a service that checks keys isn't fooled, but only if both steps use the same
  service.
- **Failed with an older version:** for runs that failed before the file was
  upgraded to 0.3, attempts that were waiting for a retry in *other* parallel
  branches are not remembered. (The failed steps themselves are.)
