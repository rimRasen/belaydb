# belaydb Python API: Going on in a fresh round

Part of the contract in [`API.md`](../API.md); section numbers are global. The
guide is [`docs/src/long-running.md`](../../../docs/src/long-running.md).

## 20. Going on in a fresh round

### `belaydb.continue_as_new(*args, **kwargs) -> NoReturn`

Ends this round of the run and calls the workflow again from its beginning with
these arguments and an empty history (G17). For workflows that loop for a long
time: every time a run is resumed, its whole history is read.

- The same call in sync and in async workflows, without `await`. It never
  returns. Like a suspension (section 5) it is a `BaseException`: `except
  Exception` doesn't catch it, `finally` blocks run. Code that swallows it can't
  stop it: when the workflow function ends, the next round is stored.
- It is still the same run, with the same ID. Handles and `result()`, a parent
  that waits, the queue, unread messages and unfinished children stay. The
  steps, sleeps and `patched` answers of the old round are deleted.
- All or nothing: after a crash the run is in the old round with its whole
  history, or in the new one.
- `idempotency_key()` and the default IDs of children (section 13) contain the
  round from the second one on, so they are never those of an earlier round.
- `app.start` with the same ID compares with the arguments of the first round.
- Call it in the workflow itself. In a step or outside a workflow:
  `NotInWorkflowError`. In a parallel branch, or while one is unfinished:
  `BelayError`. Await or cancel those tasks first.
- `TypeError`: the arguments don't fit the workflow function or are not JSON.
  Arguments over the size limit fail the run with `PayloadTooLargeError`.
- If the code left out a step of its history, the run fails with a divergence
  error, as when it returns (G10).
