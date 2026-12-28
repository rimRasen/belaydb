# belaydb Python API: Durable sleep and workers

Part of the contract in [`API.md`](../API.md); section numbers are global.

## 5. Durable sleep and suspension

```python
belaydb.sleep(seconds: float) -> None            # in a sync workflow
await belaydb.sleep_async(seconds: float) -> None # in an async workflow
```

- Only inside a running workflow (not inside a step); elsewhere raises
  `belaydb.NotInWorkflowError`. Negative values, infinity and NaN raise
  `ValueError`.
- `0` records a step and returns at once.
- Otherwise the deadline is recorded, the run is **suspended** and the call
  does not return: the worker stops executing the run (by unwinding it with
  an internal `BaseException`, so `except Exception` in workflow code does not
  swallow it) and moves on. After the deadline any worker resumes the run by
  replaying it from the start; the replayed `sleep` returns immediately.
- In an async workflow, a sleep suspends the run only when no other branch can
  go on (section 7).
- A scheduled retry suspends the run in the same way, but at once.
- A step that says "not yet" (section 21) suspends it like a sleep.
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
  `min(poll_interval, time until app's next_wake_at)` and polls again. With
  all `concurrency` slots busy it waits for one to become free.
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
  DECISIONS); after fixing the code, `handle.retry()` continues it. Storage
  errors are logged and the run is abandoned (it will be retried by lease
  expiry); while polling, they are logged and the worker tries again after
  `poll_interval`.
- When the worker returns, tasks that branches of a suspended or abandoned
  run left on its event loop are cancelled.
- Logging uses the `logging` module, logger `"belaydb"`. Payloads (inputs,
  results, and the message text of errors raised by user code) are never
  logged; exception class names and workflow ids may be.
- **Every record is structured.** `record.belaydb` is a dict with `event` and
  the facts as fields. Events about one execution of a run have `workflow_id`,
  `workflow` (name), `attempt` and `worker_id`; the others have `worker_id`.
  `JsonLogFormatter` (section 10) writes them as JSON.

| `event` | Level | More fields |
|---|---|---|
| `worker_started`, `worker_stopped` | INFO | |
| `run_started`, `run_suspended` | DEBUG | |
| `run_completed` | INFO | |
| `run_continued` | INFO | `round`: the one that begins (section 20) |
| `run_failed` | WARNING | `error_type` |
| `run_diverged` (followed by `run_failed`) | WARNING | `error` |
| `run_given_up` (recovery limit reached) | ERROR | `workflow_id`, `workflow` |
| `step_retry` | INFO | `step`, `step_name`, `error_type`, `failures`, `wake_at_ms` |
| `step_not_yet` (section 21) | DEBUG | `step`, `step_name`, `wake_at_ms` |
| `step_failed` (no retries left, or "not yet" for too long) | INFO | `step`, `step_name`, `error_type`, `failures` |
| `lease_lost` | INFO | |
| `runs_pruned` (section 16) | INFO | `runs` |
| `prune_failed` | WARNING | `error` |
| `telemetry_failed` (section 17; once per App) | WARNING | `error_type` |
| `workflow_unknown` (once per name) | WARNING | `workflow` |
| `claim_failed` | WARNING | `error` |
| `storage_error` | WARNING | `error` |
| `release_failed` | WARNING | `error_type` |
| `engine_error` | ERROR | `error` |
| `internal_error` (with traceback) | ERROR | |
| `shutdown_error` (with traceback) | DEBUG | |

`run_completed` and `run_failed` are logged after the result is committed. A
crash in between loses the record, never the result. `error` is always text of
the engine, never of user code.
