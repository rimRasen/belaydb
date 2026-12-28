# belaydb Python API: Workflows and steps

Part of the contract in [`API.md`](../API.md); section numbers are global.

## 3. Defining workflows and steps

```python
@app.workflow(name: str | None = None)
@app.step(name: str | None = None, retry: Retry | None = None, timeout: float | None = None,
          check_args: bool = True)
```

Both are called with parentheses (`@app.workflow()`), always.

- **Name.** Defaults to the function's `__qualname__`. Names identify
  workflows in the database and steps in a workflow's history, so renaming a
  step breaks replay of runs that already recorded it (a `DivergenceError`).
  Two workflows with the same name in one `App` raise `ValueError` at
  decoration. Step names need not be unique.
- **Step identity** inside a run is (position, name): the n-th step call of
  the run, counting from 0 in call order, including `belaydb.sleep` calls.
  Parallel branches count their own steps (section 7).
  Workflow code must call steps in the same order on every replay given the
  same input and step results (determinism). Use steps for anything that
  reads the clock, randomness, files, the network or other state.
- **Calling a step outside a running workflow** runs the function directly,
  with no durability, retries or timeout. This keeps steps testable as plain
  functions. `belaydb.idempotency_key()` raises `belaydb.NotInStepError`
  there.
- **Inside a workflow**, a step call:
  1. if the step's result is recorded: returns it (or raises its recorded
     `StepError`) without running the function. If a *different* step is
     recorded there, or failed there and is waiting for its retry, the run
     fails with a `DivergenceError`, also without running the function. The
     same happens if the recorded call had other arguments (see below);
  2. otherwise runs the function; on return, records the JSON-encoded result
     and returns it **as decoded from JSON** (so the first run and a replay
     see the same value, e.g. tuples become lists);
  3. on `belaydb.NotYet`: executes it again later (section 21);
  4. on any other exception (any `Exception` subclass): reports the failure. If the
     retry policy allows another attempt, the run is suspended (section 5)
     and the call does not return. If not, the failure is recorded and
     `belaydb.StepError` is raised into the workflow (also on replay).
     `BaseException`s that are not `Exception`s (`SystemExit` from
     `sys.exit()`, `KeyboardInterrupt`) are not caught as step failures: they
     go through to the workflow, unrecorded and without a retry.
     A step's error is recorded as `{"type": <exception class __name__>,
     "message": str(exc)}` of the last failed execution; `StepError` carries
     the same `.error_type` and `.message`. A `StepError` that the workflow
     does not catch fails the run with error type `"StepError"`.
- **Retry.** `belaydb.Retry(max_attempts: int = 3, initial_backoff: float =
  1.0, max_backoff: float = 60.0)`, seconds. `max_attempts` counts all
  executions that fail in a row, so `1` means no retry. A "not yet" (section 21)
  starts the count again. Default when `retry` is omitted: no retry
  (`max_attempts=1`). Invalid values raise `ValueError` at construction.
  Delays follow the engine: exponential, capped, with equal jitter.
- **Timeout** (`timeout=` seconds) is supported on `async def` steps only. It
  cancels the step (`asyncio.wait_for`) and counts as a failure with error
  type `TimeoutError`. On a plain `def` step it raises `TypeError` at
  decoration: Python threads cannot be interrupted, and a timeout that lets
  the function keep running in the background would hide side effects.
- **Argument check.** With a step's result, a fingerprint (hash) of the
  arguments is recorded, taken before the function runs. On replay it must
  match, or the run fails with a `DivergenceError`: the result belongs to
  another call, for example because two calls of the same step swapped places.
  - `None`, booleans, numbers, strings, bytes, lists, tuples and dicts count by
    value; a tuple equals a list, the order of dict keys doesn't matter. Any
    other object counts only by its class name, so a client or a connection can
    be passed. `f(1, b=2)` equals `f(1, 2)`. Defaults that the call leaves out
    are not part of it.
  - Data that can't be read this way, such as a list containing itself, is not
    checked.
  - A step that failed and waits for its retry may get other arguments.
  - `check_args=False` turns it off for a step whose arguments may differ
    between replays, such as a timestamp read in the workflow. Anything but a
    `bool` raises `TypeError` at decoration.
- **Arguments and results** must be JSON-serializable (`json.dumps` with
  default settings). Workflow input is stored as
  `{"args": [...], "kwargs": {...}}`. A non-serializable value raises
  `TypeError`: at `app.start` for workflow arguments (nothing is recorded),
  and for a step result raised straight into the workflow from the step call
  (not a `StepError`; the step is not retried).
- **Size limit.** A value whose JSON is over `max_payload_bytes` raises
  `PayloadTooLargeError` in the same places as the `TypeError` above. As a
  workflow's result it fails the run with that error type. Store large data
  elsewhere and pass a reference. Error messages over 10,000 characters are
  cut.
- **Dropped steps.** If the workflow returns without calling every step its
  history has on the main line, the run fails with a `DivergenceError`: the
  code changed while the run was in flight. Parallel branches are not checked,
  since a branch may be cancelled before it repeats all its steps. Nor is a
  workflow that raises.
- **Workflow result.** Returning a value completes the run with that value
  (JSON). Raising an exception completes the run as failed with
  `{"type": <exception class __name__>, "message": str(exc)}`. That includes
  `SystemExit` and `asyncio.CancelledError`; neither stops the worker.
