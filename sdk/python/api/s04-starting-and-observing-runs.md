# belaydb Python API: Starting and observing runs

Part of the contract in [`API.md`](../API.md); section numbers are global.

## 4. Starting and observing runs

```python
app.start(workflow_fn, *args, workflow_id: str | None = None, **kwargs) -> WorkflowHandle
app.handle(workflow_id: str) -> WorkflowHandle
```

- `workflow_fn` is a function decorated with `@app.workflow()`. Anything else
  raises `TypeError`.
- `workflow_id` defaults to a random UUID4 string. Starting an id that
  already exists does **not** create a second run (G2) and returns a handle to
  the existing run; if that run has a different workflow name,
  `belaydb.WorkflowConflictError` is raised instead. If it was started with
  different arguments, those are ignored and `belaydb.InputMismatchWarning` is
  emitted (compared as JSON text; the warning never shows the arguments).
- `app.start` only records the run; a worker executes it.

`WorkflowHandle`:

- `.workflow_id: str`
- `app.handle(id)` itself never touches the database and never raises; every
  method of a handle whose id does not exist raises `belaydb.NotFoundError`.
- `.status() -> str`: `"pending"`, `"completed"`, `"failed"` or
  `"cancelled"`.
- `.result(timeout: float | None = None, poll_interval: float = 0.1)`:
  waits (polling the database, real time) until the run is finished, then
  returns the decoded result, or raises `belaydb.WorkflowFailedError` (with
  `.error_type` and `.message`) or `belaydb.WorkflowCancelledError`. Raises
  `TimeoutError` if `timeout` passes first. Does not run the workflow itself.
- `.cancel()`: cancels the run. Cancelling a cancelled run is a no-op;
  cancelling a completed or failed run raises `belaydb.AlreadyFinishedError`.
  A worker executing it stops at its next engine call.
- `.retry()`: puts a **failed** run back to `"pending"`, for example after
  fixing the bug or rolling back the deployment that failed it. Recorded steps
  are kept, so it continues where it failed. In each branch, if the last
  recorded step is a failure, it is forgotten and that step runs again with a
  fresh `Retry` budget; failures the workflow went on from are kept. A run in
  any other state raises `belaydb.NotFailedError`.
- `.history() -> list[StepRecord]`: recorded steps in order;
  `StepRecord(index: int, name: str, ok: bool, value: Any, branch: str = "")`,
  the main line (`branch=""`) first, then each parallel branch; `value` is the
  decoded result, or for a failed step a dict `{"type", "message"}` with
  `ok=False`, or for a sleep `{"sleep_until_ms": int}` with `ok=True` and the
  name `"belaydb.sleep"`.
