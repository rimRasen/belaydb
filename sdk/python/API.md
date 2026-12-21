# belaydb Python API (v0.1 contract)

This is the contract for the Python SDK (milestone M5). The implementation in
`python/belaydb/` must behave as written here, and the black-box tests in
`tests/` are written from this file alone. Where this file and the code
disagree, one of them is a bug: fix the code or change this file on purpose,
never silently.

Layers:

- `belaydb._native` (Rust, PyO3): thin bindings to the engine. Typed in
  `python/belaydb/_native.pyi`. Not public API.
- `belaydb` (pure Python): everything below.

## 1. Quick example

```python
import belaydb

app = belaydb.App("orders.db")

@app.step(retry=belaydb.Retry(max_attempts=5, initial_backoff=1.0, max_backoff=60.0))
def charge(order_id: str, cents: int) -> dict:
    key = belaydb.idempotency_key()          # same on every retry of this step
    return payments.charge(order_id, cents, idempotency_key=key)

@app.step()
def send_receipt(order_id: str, charge: dict) -> None:
    email.send(order_id, charge["id"])

@app.workflow()
def process_order(order_id: str, cents: int) -> str:
    receipt = charge(order_id, cents)
    belaydb.sleep(3600)                      # durable: survives restarts
    send_receipt(order_id, receipt)
    return receipt["id"]

handle = app.start(process_order, "o-42", 1999, workflow_id="order-o-42")
app.run_worker(until_idle=True)              # or app.run_worker() forever
print(handle.result())
```

## 2. `App`

```python
belaydb.App(
    path: str | os.PathLike,
    *,
    lease_seconds: float = 30.0,
    synchronous: Literal["full", "normal"] = "full",
    clock: belaydb.ManualClock | None = None,
)
```

- Opens (creating if needed) the database at `path`. All the storage
  refusals apply (network file systems, foreign databases, newer schema);
  they raise `belaydb.StorageError`.
- Every engine warning (for example `synchronous="normal"`) is emitted with
  `warnings.warn(..., belaydb.DurabilityWarning)` once, at open.
- `clock`: for tests only. A `ManualClock` makes all engine time manual (see
  section 9). Default: the real clock.
- An `App` is safe to share between threads. Several `App`s (in one or
  several processes) may open the same file.
- `app.close()` closes the engine; the `App` is also a context manager.
  Using it after `close()` raises `belaydb.BelayError`.

## 3. Defining workflows and steps

```python
@app.workflow(name: str | None = None)
@app.step(name: str | None = None, retry: Retry | None = None, timeout: float | None = None)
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
     `StepError`) without running the function;
  2. otherwise runs the function; on return, records the JSON-encoded result
     and returns it **as decoded from JSON** (so the first run and a replay
     see the same value, e.g. tuples become lists);
  3. on an exception (any `Exception` subclass): reports the failure. If the
     retry policy allows another attempt, the run is suspended (section 5)
     and the call does not return. If not, the failure is recorded and
     `belaydb.StepError` is raised into the workflow (also on replay).
     `BaseException`s that are not `Exception`s (`KeyboardInterrupt`,
     `SystemExit`) are not caught as step failures.
     A step's error is recorded as `{"type": <exception class __name__>,
     "message": str(exc)}` of the last failed execution; `StepError` carries
     the same `.error_type` and `.message`. A `StepError` that the workflow
     does not catch fails the run with error type `"StepError"`.
- **Retry.** `belaydb.Retry(max_attempts: int = 3, initial_backoff: float =
  1.0, max_backoff: float = 60.0)`, seconds. `max_attempts` counts all
  executions, so `1` means no retry. Default when `retry` is omitted: no retry
  (`max_attempts=1`). Invalid values raise `ValueError` at construction.
  Delays follow the engine: exponential, capped, with equal jitter.
- **Timeout** (`timeout=` seconds) is supported on `async def` steps only. It
  cancels the step (`asyncio.wait_for`) and counts as a failure with error
  type `TimeoutError`. On a plain `def` step it raises `TypeError` at
  decoration: Python threads cannot be interrupted, and a timeout that lets
  the function keep running in the background would hide side effects.
- **Arguments and results** must be JSON-serializable (`json.dumps` with
  default settings). Workflow input is stored as
  `{"args": [...], "kwargs": {...}}`. A non-serializable value raises
  `TypeError`: at `app.start` for workflow arguments (nothing is recorded),
  and for a step result raised straight into the workflow from the step call
  (not a `StepError`; the step is not retried).
- **Workflow result.** Returning a value completes the run with that value
  (JSON). Raising an `Exception` completes the run as failed with
  `{"type": <exception class __name__>, "message": str(exc)}`.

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
  `belaydb.WorkflowConflictError` is raised instead.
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
- `.history() -> list[StepRecord]`: recorded steps in order;
  `StepRecord(index: int, name: str, ok: bool, value: Any, branch: str = "")`,
  the main line (`branch=""`) first, then each parallel branch; `value` is the
  decoded result, or for a failed step a dict `{"type", "message"}` with
  `ok=False`, or for a sleep `{"sleep_until_ms": int}` with `ok=True` and the
  name `"belaydb.sleep"`.

## 5. Durable sleep and suspension

```python
belaydb.sleep(seconds: float) -> None            # in a sync workflow
await belaydb.sleep_async(seconds: float) -> None # in an async workflow
```

- Only inside a running workflow (not inside a step); elsewhere raises
  `belaydb.NotInWorkflowError`. Negative values raise `ValueError`.
- `0` records a step and returns at once.
- Otherwise the deadline is recorded, the run is **suspended** and the call
  does not return: the worker stops executing the run (by unwinding it with
  an internal `BaseException`, so `except Exception` in workflow code does not
  swallow it) and moves on. After the deadline any worker resumes the run by
  replaying it from the start; the replayed `sleep` returns immediately.
- A scheduled retry suspends the run in the same way.
- Workflow code must not catch `BaseException` broadly (bare `except:`);
  doing so breaks suspension. This is documented, not enforced.

## 6. Workers

```python
app.run_worker(
    *,
    concurrency: int = 4,
    poll_interval: float = 1.0,
    until_idle: bool = False,
    stop: threading.Event | None = None,
) -> None
```

- Claims runnable runs (up to `concurrency` at a time), executes them, and
  repeats. Each worker has a random worker id.
- **Lease renewal**: while a run executes, its lease is renewed every
  `lease_seconds / 3` (real time, in a background thread). If renewal finds
  the lease lost (expired and claimed elsewhere, or the run cancelled), the
  run is abandoned at its next engine call: no further step results or
  completion are written for it by this worker.
- **Sync workflows** run in a thread pool of `concurrency` threads. **Async
  workflows** (`async def`) run on one asyncio event loop owned by the worker,
  in its own thread. Engine calls from async code run in a thread
  (`asyncio.to_thread`) so they never block the loop.
- **Idle**: when nothing is claimable, the worker waits
  `min(poll_interval, time until app's next_wake_at)` and polls again.
- `until_idle=True`: return once nothing is claimable, nothing is executing,
  and no suspended run's deadline is at or before the current engine time.
  (With a `ManualClock`, advance the clock and call again to process
  suspended runs.) Intended for tests and scripts.
- `stop`: return after `stop` is set and executing runs have finished or
  been abandoned. Runs not finished are left to lease expiry or released.
- **Unregistered workflows.** A claimed run whose workflow name this `App`
  has not registered is released at once (lease given back, a warning logged
  once per name) and not claimed again by this worker process, so another
  deployment that knows the workflow can run it. It is not failed.
- Exceptions inside a run never kill the worker. Engine errors that mean the
  run cannot continue (`LeaseLostError`) abandon the run. A
  `DivergenceError` completes the run as **failed** with error type
  `"DivergenceError"` (the run cannot make progress with this code; see
  DECISIONS). Storage errors are logged and the run is abandoned (it will be
  retried by lease expiry).
- Logging uses the `logging` module, logger `"belaydb"`. Payloads (inputs,
  results, and the message text of errors raised by user code) are never
  logged; exception class names and workflow ids may be.

## 7. Async workflows and steps

- `@app.workflow()` and `@app.step()` accept `async def` functions.
- An async workflow awaits async steps (`await charge(...)`) and may call
  sync steps directly (they run inline on the loop thread; keep them short).
- A sync workflow calling an async step raises `TypeError`.
- `belaydb.sleep_async` in async workflows; `belaydb.sleep` there raises
  `TypeError`. `belaydb.sleep_async` in a sync workflow raises `TypeError`
  when awaited (it is an `async def`, so it cannot raise before).
- **Parallel branches.** Every task that workflow code creates
  (`asyncio.gather`, `asyncio.TaskGroup`, `asyncio.create_task`) is a branch
  that numbers its own steps from 0. Branches are numbered in the order they
  are created: `"0"`, `"1"`, and `"1.0"` for the first one created inside
  `"1"`. So a replay gives every branch its own results, whichever finishes
  first. Step calls passed straight to `gather`, as in `gather(a(), b())`, are
  made by the caller and count in the caller's branch.
- **Do not let completion order steer a workflow.** It can differ on a replay.
  Do not use `asyncio.as_completed`, `asyncio.wait(..., FIRST_COMPLETED)` or
  queues between branches to decide which steps to call. If two calls of the
  same step swap places, the engine cannot detect it.
- When one branch suspends the run (a sleep or a scheduled retry), steps still
  executing in other branches are not recorded and run again on resume (G4).
- Calling an async step outside a workflow returns the coroutine of the
  plain function, which the caller awaits (no durability), like section 3.

## 8. Errors

All public errors derive from `belaydb.BelayError(Exception)`.

| Error | When |
|---|---|
| `StorageError` | Database failure; `.retryable: bool` (busy) |
| `NotFoundError` | Unknown workflow id |
| `AlreadyFinishedError` | Changing a run in a terminal state |
| `WorkflowConflictError` | `start` with an existing id of another workflow |
| `WorkflowFailedError` | `handle.result()` of a failed run; `.error_type`, `.message` |
| `WorkflowCancelledError` | `handle.result()` of a cancelled run |
| `StepError` | Inside a workflow: a step failed for good; `.step_name`, `.error_type`, `.message`, `.attempts` |
| `DivergenceError` | Replay called a different step than the history has |
| `NotInWorkflowError` | `sleep` outside a workflow |
| `NotInStepError` | `idempotency_key()` outside a step |
| `LeaseLostError` | Internal; only visible when using `_native` directly |

`DurabilityWarning(UserWarning)` is the warning category of section 2.

## 9. Testing support

```python
clock = belaydb.ManualClock(start_ms: int = 1_767_225_600_000)
clock.advance(seconds: float) -> None
clock.set(ms: int) -> None        # jump, e.g. backward
clock.now_ms() -> int
app = belaydb.App(path, clock=clock)
```

With a `ManualClock`, engine time (leases, deadlines) moves only when the test
moves it. Real-time behaviour (lease renewal thread, `poll_interval`,
`result(timeout=...)`) still uses real time. A `ManualClock` belongs to one
`App`.

## 10. Other helpers

- `belaydb.idempotency_key() -> str`: inside a step, the stable key for this
  step of this run (engine's `step_idempotency_key`). Same on every retry and
  replay, different for every other step.
- `belaydb.version()`, `belaydb.sqlite_version()`: as today.

## 11. Not in v0.1

Messages and signals, child workflows, queues, workflow versioning, cron,
custom serializers. Calling a workflow function directly (not via
`app.start`) inside another workflow is not supported in v0.1: it runs the
function inline as plain code.
