# belaydb Python API: Errors, testing, helpers, out of scope

Part of the contract in [`API.md`](../API.md); section numbers are global.

## 8. Errors

All public errors derive from `belaydb.BelayError(Exception)`.

| Error | When |
|---|---|
| `StorageError` | Database failure; `.retryable: bool` (busy) |
| `DatabaseReplacedError` | A `StorageError`, never retryable: the write-ahead log was deleted under the open database, usually by another copy of SQLite in this process (assumption A7). Every call on this `App` fails from then on, and `run_worker` ends with it. Close the `App`, then open the file again |
| `SqlError` | Your own SQL failed or was refused, or its transaction is over; `.sqlite_errorcode` (section 15) |
| `NotFoundError` | Unknown workflow id |
| `AlreadyFinishedError` | Changing a run in a terminal state |
| `WorkflowConflictError` | `start` with an existing id of another workflow |
| `WaitTimeoutError` | `recv` or `child.result` got nothing in time; also a `TimeoutError` (sections 12, 13) |
| `WorkflowFailedError` | `handle.result()` of a failed run; `.error_type`, `.message` |
| `WorkflowCancelledError` | `handle.result()` of a cancelled run |
| `NotFailedError` | `handle.retry()` of a run that is not failed |
| `PayloadTooLargeError` | Input, step result or workflow result over `max_payload_bytes` |
| `StepError` | Inside a workflow: a step failed for good; `.step_name`, `.error_type`, `.message`, `.attempts` (all executions) |
| `DivergenceError` | Replay called a different step than the history has, or fewer |
| `NotInWorkflowError` | `sleep`, or a function of sections 12, 13 and 18, outside a workflow |
| `NotInStepError` | `idempotency_key()` outside a step |
| `LeaseLostError` | Internal; only visible when using `_native` directly |

`.error_type` of a `WorkflowFailedError` can also be `"RecoveryLimitError"`
(section 2, `max_recoveries`); there is no exception class of that name.

`NotYet` (section 21) is not in the list: it is no error.

Warning categories, both `UserWarning`s: `DurabilityWarning` (section 2) and
`InputMismatchWarning` (section 4).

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
- `belaydb.JsonLogFormatter`: a `logging.Formatter` that writes each record as
  one line of JSON: `time` (UTC), `level`, `logger`, `message`, the fields of
  the event (section 6), and `exception` with the traceback if there is one.
  Works for records of other loggers too.
- The command `belaydb`, also `python -m belaydb`: list, show, cancel and
  retry runs, show queues. Described in `docs/src/cli.md`.
- `belaydb.version()`, `belaydb.sqlite_version()`: as today.

## 11. Not supported

Custom serializers. Calling a workflow function
directly inside another workflow runs it inline as plain code; use
`belaydb.start_child` (section 13).
