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
