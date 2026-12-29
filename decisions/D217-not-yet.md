# Decisions: a step that says "not yet"

Index: [`DECISIONS.md`](../DECISIONS.md).

**D217. `NotYet`: a step can ask to be called again later, without failing (2026-12-28, for the release after 0.3.0).** Whoever waits for something outside had two ways, and both are wrong. A loop of `look` and `sleep` saves two steps per look and reads them all again on each resume. A step that raises "still running" and is retried (D208, `job_watcher.py`) keeps the history short, but every look counts as a failure: it fills the log and the traces with errors, uses up the retries that a real failure needs, and grows its delay. Now the step says it:

```python
raise belaydb.NotYet(60, timeout=3 * 24 * 3600)      # look again in a minute, for three days at most
```
```ts
throw new NotYet(60_000, { timeoutMs: 3 * 24 * 3600_000 });
```

*How it differs from a retry*

| | Failure and retry | Not yet |
|---|---|---|
| Who sets the delay | the policy: growing, with jitter | the step, each time, exactly |
| What ends it | `max_attempts` failures | `timeout`, counted from the first "not yet"; without it, nothing |
| Other branches of an async run | the whole run is suspended at once | they go on; it waits like a parallel sleep (D156) |
| Log, trace | `step_retry` at INFO, span with an error | `step_not_yet` at DEBUG, span with the outcome `not_yet` |

The third row is the important one. A branch that looks every minute would otherwise interrupt a ten-minute step in another branch at every look, and that step would never finish.

*What is stored*
- **One row, however often the step looks**: the step's row in `waits`, whose deadline is the time of the next look. Schema v13 adds two columns: `attempts` (executions so far) and `since_ms` (the first "not yet"). `attempts IS NULL` means an ordinary wait or sleep. No payload is stored.
- Because it is a row in `waits`, what holds for waits holds here without new code: another step name at its place is a divergence (G10), `patched` knows the run was here (G15), a new round, a cancel or a failure of the run removes it, a parked run gives its queue slot back.
- Once the step ends, only its checkpoint is left. Its `attempts` count *all* executions, those that said "not yet" included: that is what the field always promised. So `StepError.attempts` can be larger than `max_attempts`.

*Rules*
- **The step isn't executed again before its time, whatever wakes the run** (new guarantee G18). A message for another branch, or a worker that died, can cause a replay earlier. So before an SDK executes a step it asks `Engine::postponed_until`. The time is the wall clock, as in G8.
- **Retries count failures in a row.** A "not yet" is an answer, so it sets the count of failures back to zero. Otherwise a watch of three days would end with the third short network failure. Without a `timeout`, a step that alternates between the two goes on for ever; that is what "no timeout" says.
- **`timeout`** is measured from the first "not yet", which a crash or a failure in between doesn't change. The last look happens at the deadline, not up to one delay before it, and also if no worker was running at that time: an answer that is there wins (as D140). If that look says "not yet" again, the step fails for good with a `StepError` whose `error_type` is `WaitTimeoutError`, without using retries. The limit is the one in the latest `NotYet`, so new code can extend a wait that is going on, as it can with `max_attempts`.
- **The step's own `timeout`** limits one execution, as before. Running out of it is a failure, not a "not yet".
- **Cancelling** the run ends the wait at once. A look that is being executed can't store anything afterwards (G6).
- **`continue_as_new`** isn't needed for the wait itself, whose history doesn't grow. It is refused while a parallel branch waits, as for other waits. The next round begins its waits anew.
- **Retrying a failed run** whose step ran out of time removes that outcome, as for any failed step, and the time counts from the beginning.
- **Recoveries**: a stored "not yet" is progress and sets the count to zero, as a stored failure does (G4).
- **The idempotency key** is the same for every look (G4). A step should only look; one that acts first and then says "not yet" acts again each time.
- **Transaction steps** can say it too: their SQL is undone, as after a failure.
- In a plain call outside a workflow, `NotYet` is just raised. A step called in another step passes it on to the outer one.

*Why an exception*
- It can be raised in a helper that finds out, and the step's return type stays what it was. Rejected: a return value (`return NotYet(60)`), which every type and every caller in a test would have to know, and which a helper can't use.
- It is an `Exception`, not a `BaseException`: it is raised by the user's code, for the caller. If the step's own `except Exception` catches it, that is visible there.
- `timeout` stands in `NotYet`, next to the delay, and not in `@app.step`: the step knows both, for example from its arguments or from a `Retry-After` header. Same meaning and same words as in `recv(timeout=...)`.

*Rejected*
- **A flag on `Retry`** (`Retry(..., not_an_error=StillRunning)`): the count, the delay and the interruption of other branches would still be those of a failure.
- **A row for every look**: the growing history is the problem to solve. The number of looks and the time of the first one are kept.
- **A workflow function** `wait_until(step, every=60)`: it would need the same engine support and could not take the delay from the answer.
- **Suspending the run inside the engine call**, as a retry does: see the third row above.
- **A text for people in `NotYet`**, shown by `belaydb show`: useful, but it is a payload, with the rules for those. Can be added later.

*Checked*: the second simulator predicts every answer; Python workers are killed while their steps say "not yet"; 34 bugs planted one at a time (13 engine, 13 Python, 8 TypeScript) are all noticed, four of them only after new tests. Numbers in `docs/src/correctness-engine.md` and `docs/src/correctness-sdks.md`. Not tested: power loss of its own.

**D218. After a release, `main` gets the day of publication in the changelog (2026-12-29).** The tag `v0.3.0` has the planned day, 2026-12-24, in its `CHANGELOG.md`; the release came out on 2026-12-29. Rejected: a new commit with the right date before the tag, because every check, the dry run and the nightly run would have had to pass again for one line, while GitHub was short of Macs.
