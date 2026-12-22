# Decisions D197 onward: changing code under running workflows (M12)

Index and rules: [`DECISIONS.md`](../DECISIONS.md).

**D197. `belaydb.patched("name")` tells old and new runs apart.** Changing the steps of a workflow makes unfinished runs diverge (G10). With

```python
if belaydb.patched("new-tax-api"):
    tax = tax_v2(order)
else:
    tax = tax_v1(order)
```

runs that already went past this point with the old code take the `else` branch, all others the new one. Each run always gets the same answer at the same place. When no old run is left, the `if` and the old code are deleted.
- *What counts as "already past":* anything stored in this branch at the current step index or later (a checkpoint, a failed attempt that waits for its retry, a sleep, a wait), or anything stored in a child branch created from here on. Without the second part, an old run that began with parallel branches would look new. So the engine needs the next step index **and** the next child number.
- *Only "yes" is stored*, in the same transaction as the check, under the run's lease. "No" follows from the history, which only grows.
- *Its own table, not a marker in the history.* A marker takes a step index and moves every later step by one. The idempotency key is made from the index (G4). If the process died inside `charge` before its result was saved, and the new code then calls `charge` after a marker, the key would be another one and the customer would pay twice. With a table nothing moves. It also makes the clean-up simple: deleting the `if` needs no intermediate version, as it does with markers.
- *Per place, not per run.* The answer belongs to (branch, step index, name). In a loop, a run can answer "no" for the first rounds and "yes" for later ones. Whoever wants one answer for the whole run calls it once at the top and keeps the variable. This must be in the guide.
- Rejected: a version number per workflow, with workers that keep old code (needs two deployments side by side); marking runs with a hash of the code (any comment would count as a change); continuing silently with a changed history.

*Tests to write first:* old run with a step after the point; with a failed attempt, a sleep, a `recv` at the point; with only child branches; nested branches; a run that ended exactly before the point; the same answer after a kill; the key of the next step unchanged by `patched`; two workers (lease lost); upgrade of a v9 file; prune removes the rows. Both SDKs.
