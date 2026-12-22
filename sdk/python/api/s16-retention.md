# belaydb Python API: Deleting old runs

Part of the contract in [`API.md`](../API.md); section numbers are global.

## 16. Deleting old runs

### `app.prune(*, older_than: float, failed: bool = False) -> int`

Deletes runs that finished at least `older_than` seconds ago (0 or more), with
their steps and messages, and returns how many. It can't be undone.

- Completed and cancelled runs; failed ones only with `failed=True`.
- What is kept, although it is old enough, is said in guarantee G14: families
  that are not over as a whole, results that a run may still ask for, starts
  that count for a rate limit.
- It deletes in batches, each in its own transaction. After an error or a crash
  some are deleted and the others are not; calling it again goes on.
- In workflow code it raises `RuntimeError`; in a step it is allowed.
- Afterwards the workflow id is unknown (`NotFoundError`, also for whoever waits
  in `handle.result()`) and free: `app.start` with it starts a new run.

### `App(..., retention: float | None = None)`

With a number of seconds (more than 0), each worker of this App does the same as
`app.prune(older_than=retention)`: when it starts, then about once a minute of
real time, and at once again while there is more. Failed runs are never deleted
this way. With `until_idle`, the worker returns only after all of it is deleted.
Default: nothing is ever deleted.

A storage error while deleting is logged (`prune_failed`) and tried again a
minute later. It never stops the worker.
