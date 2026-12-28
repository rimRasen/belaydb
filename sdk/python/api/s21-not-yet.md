# belaydb Python API: A step that says "not yet"

Part of the contract in [`API.md`](../API.md); section numbers are global. Why it
is so: D214.

## 21. A step that says "not yet"

### `belaydb.NotYet(after: float, *, timeout: float | None = None)`

An exception to raise in a step that has nothing to return yet. belaydb executes
the step again after `after` seconds. For steps that ask something outside, such
as whether a build is over.

```python
@app.step(retry=belaydb.Retry(5))
def wait_for_build(build):
    state = ask_the_server(build)          # if this fails, it is retried
    if state == "running":
        raise belaydb.NotYet(60, timeout=3 * 24 * 3600)
    return state
```

- **Not before its time.** Once the "not yet" is stored, the step isn't executed
  again until `after` seconds later by the wall clock, whatever wakes the run and
  however often its worker dies (G18). `0` means at once.
- **No failure.** It uses up no retries, and sets the count of failures back to
  zero: `max_attempts` counts failures in a row, without a "not yet" in between.
- **`timeout`** is how long the step may go on saying "not yet", counted from the
  first time. Its last execution is due at the end of that time, or later if no
  worker was running. A result still counts then. If it says "not yet" again, the
  step has failed for good: `StepError` with the `error_type` `"WaitTimeoutError"`,
  without a retry. The `timeout` of the latest `NotYet` counts. Without one, there
  is no end.
- **One step in the history,** when it is over; nothing before.
  `StepError.attempts` counts all executions, those that said "not yet" included.
- **In an async workflow** other branches go on meanwhile, as beside a sleep
  (section 7). When none can go on, the run is suspended.
- The step's own `timeout` (section 3) limits each execution, and running out of
  it is a failure.
- `idempotency_key()` is the same in every execution. What the step does before
  it says "not yet", it does each time.
- An execution can get the same argument objects as the one before. Don't change
  them in the step.
- In a transaction step the SQL is undone (section 15).
- Cancelling the run ends the wait. `handle.retry()` after the time was over
  begins a new one. In `continue_as_new`, it counts as an unfinished branch.
- A step that is called in another step passes `NotYet` on to it, like any
  exception. Outside a workflow it goes to the caller, and in the workflow
  function itself it is an error like any other.
- `after` and `timeout` must be finite numbers >= 0, else `ValueError` or
  `TypeError`. They are attributes of the exception, `timeout` possibly `None`.
- It is an `Exception` and no `BelayError`: a broad `except` in the step catches
  it.
