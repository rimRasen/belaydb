# Python quickstart

> **Status: alpha.** The API may change before 1.0. The contract this page
> describes is `sdk/python/API.md`; where they disagree, that file wins.

## Install

```sh
pip install belaydb
```

It needs Python 3.11 or newer. There are ready-made packages for Linux, macOS
(both arm64 and x86-64) and Windows (x86-64). On other platforms pip builds it
from source, which needs Rust.

### From a checkout

Linux / macOS:

```sh
cd sdk/python
python3 -m venv .venv
. .venv/bin/activate
pip install maturin pytest
maturin develop          # builds the Rust engine and installs `belaydb`
```

Windows (PowerShell):

```powershell
cd sdk\python
py -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install maturin pytest
maturin develop
```

On Windows, if a global `CC` environment variable points at gcc, remove it for
the session first (`Remove-Item Env:CC`); it breaks the bundled SQLite build.

## A first workflow

```python
import belaydb

app = belaydb.App("orders.db")            # one SQLite file, created if missing

@app.step(retry=belaydb.Retry(max_attempts=5, initial_backoff=1.0, max_backoff=60.0))
def charge(order_id: str, cents: int) -> dict:
    key = belaydb.idempotency_key()       # same on every retry of this step
    return payments.charge(order_id, cents, idempotency_key=key)

@app.step()
def send_receipt(order_id: str, charge_id: str) -> None:
    email.send(order_id, charge_id)

@app.workflow()
def process_order(order_id: str, cents: int) -> str:
    receipt = charge(order_id, cents)
    belaydb.sleep(3600)                   # durable: survives restarts
    send_receipt(order_id, receipt["id"])
    return receipt["id"]

handle = app.start(process_order, "o-42", 1999, workflow_id="order-o-42")
app.run_worker()                          # runs forever; see "Workers" below
```

`payments` and `email` stand for your own code. Runnable versions are in
`sdk/python/examples/`: `quickstart.py` (kill it and start it again),
`durable_agent.py` ([an AI agent that survives crashes](agents.md)),
`order_flow.py` (steps, retry, sleep) and
`async_agent.py` (an async workflow with a timed-out tool call).

## The ideas in plain language

**Workflow and steps.** A workflow is an ordinary function decorated with
`@app.workflow()`. The functions it calls that do real work (API calls, LLM
calls, database queries, reading the clock or random numbers) are steps,
decorated with `@app.step()`. Both decorators are always written with
parentheses.

**Checkpoints.** When a step returns, its result is saved to the database
before the workflow continues. Results must be JSON-serializable, and the
workflow receives the value *as read back from JSON*, the first time as well
as later: a tuple comes back as a list, dictionary keys become strings.

**Replay.** After a crash, a restart or a sleep, the engine does not resume in
the middle of your function. It runs the workflow function again from the
top. Each step call first looks for a saved result at its position; if there
is one, it returns that result without running the step. So finished steps
are never repeated, but the code *between* steps does run again.

**Why steps must be deterministic in order.** A step is identified by its
position in the run (0, 1, 2, ..., counting sleeps too) and its name. On
replay, the workflow must call the same steps in the same order, given the
same input and step results. Anything that could change between runs (the
clock, randomness, files, the network) belongs inside a step, so its value is
saved and replayed. If a replay calls a different step than the history has,
the engine detects it (a divergence) and fails the run instead of returning
the wrong result. The same happens if the workflow returns without calling
steps that its history has. Renaming or removing a step therefore breaks runs
that already recorded it; put the old code back and call `handle.retry()` to
continue them. `belaydb.patched` (new in 0.3.0) avoids this: see
[Changing workflow code](changing-code.md).

The arguments must match too. The engine keeps a fingerprint (hash) of them, so
that a result never goes to another call of the same step. Plain data counts by
value, other objects only by their class. So don't pass values that differ on
every replay, such as `time.time()`: read them in a step, or declare the step
with `@app.step(check_args=False)`.

**Suspension.** `belaydb.sleep(seconds)` saves a deadline and *suspends* the
run: the worker stops executing it and moves on to other work. Nothing waits
in memory, so the sleep survives a restart. After the deadline, any worker
picks the run up again and replays it; the replayed `sleep` returns at once.
A step waiting for its next retry is suspended the same way. Suspension
works by unwinding your function with an internal exception that is not an
`Exception`, so `except Exception:` in your workflow does not interfere. A
bare `except:` (or `except BaseException:`) would catch it, so do not use one
in workflow code.

**Failures and retries.** If a step raises, its retry policy decides what
happens. Without a `retry=` argument a step runs once. With
`belaydb.Retry(max_attempts, initial_backoff, max_backoff)` it is tried up to
`max_attempts` times in total, with exponentially growing, capped and jittered
delays. When the attempts are used up, the failure is saved and
`belaydb.StepError` is raised in the workflow (with `.step_name`,
`.error_type`, `.message` and `.attempts`), on the first run and on every
replay. Your workflow can catch it and carry on, or let it propagate, which
fails the run.

**At-least-once steps and idempotency keys.** A step whose result was not yet
saved when the process died runs again on recovery. If the step talks to an
external system, pass `belaydb.idempotency_key()` (stable for this step of
this run, across retries and replays) so that system can ignore duplicates.

**Steps that take their process down.** A step that runs out of memory or
crashes the interpreter never reports a failure, so `retry=` can't limit it.
Instead, a run whose worker disappears 20 times in a row without finishing a
step fails with the error type `RecoveryLimitError` (`App(max_recoveries=)`).

**Size limit.** Inputs and results are limited to 2 MiB of JSON each
(`App(max_payload_bytes=)`); larger ones raise `belaydb.PayloadTooLargeError`.
Every value is read again on each replay, so store large data elsewhere and
pass its path or key.

**Timeouts.** `timeout=` works on `async def` steps only: the step is
cancelled and the failure has the error type `TimeoutError`, which counts
against the retry policy. On a plain `def` step it is refused when you
decorate, because a Python thread cannot be stopped safely.

**Outside a workflow**, calling a step just calls the function: no saving, no
retries, no timeout. That keeps steps easy to unit test.

## Starting and watching runs

```python
handle = app.start(process_order, "o-42", 1999, workflow_id="order-o-42")
handle.status()        # "pending", "completed", "failed" or "cancelled"
handle.result(timeout=60)   # waits; raises WorkflowFailedError / WorkflowCancelledError
handle.history()       # saved steps: StepRecord(index, name, ok, value)
handle.cancel()
handle.retry()         # run a failed run again, from where it failed
app.handle("order-o-42")    # a handle for an existing run
```

`app.start` only records the run; a worker executes it. Starting an id that
already exists does not start a second run: you get a handle to the existing
one (or `WorkflowConflictError` if that id belongs to a different workflow).
If the arguments differ from the first start, they are ignored and you get a
`belaydb.InputMismatchWarning`.
Leave `workflow_id` out to get a random one.

## Workers

```python
app.run_worker()                      # forever
app.run_worker(until_idle=True)       # until nothing is left to do now
app.run_worker(stop=event)            # until a threading.Event is set
```

A worker claims runnable runs (up to `concurrency`, default 4), executes
them, and polls again (`poll_interval`, default 1 second, or sooner if a
sleeping run is due). Sync workflows run in a thread pool; async workflows run
on one event loop owned by the worker. An exception in one run never stops
the worker. Several workers, in one process or several, can share one
database file. While a run executes, its lease is renewed in the background;
if a worker dies, another one takes the run over once the lease
(`App(lease_seconds=30)`) expires.

Open the `App` in each process. One that was opened before a `fork()`
(`multiprocessing` on Linux before Python 3.14, `gunicorn --preload`) raises
`belaydb.StorageError` in the child.

`until_idle=True` returns when nothing is runnable and nothing is executing,
even if some runs are sleeping until later. It is meant for scripts and tests.

## Async

```python
@app.step(timeout=10)
async def ask_model(prompt: str) -> str: ...

@app.workflow()
async def agent(question: str) -> str:
    answer = await ask_model(question)
    await belaydb.sleep_async(5)
    return answer
```

Run parts of a workflow in parallel with `asyncio.gather` or
`asyncio.TaskGroup`:

```python
async def research(topic: str) -> str:
    page = await fetch(topic)
    return await summarize(page)

@app.workflow()
async def report(a: str, b: str) -> list[str]:
    return await asyncio.gather(research(a), research(b))
```

Each parallel branch numbers its own steps, so on replay each one gets its own
results back, whichever finished first. Two rules:

- Don't let *which branch finishes first* decide what runs next
  (`asyncio.as_completed`, `asyncio.wait(..., FIRST_COMPLETED)`, queues
  between branches). That order can change on a replay. The engine then fails
  the run if a step's name or arguments don't match the history, but it can't
  notice every such change.
- If one branch waits for a retry, the whole run is suspended at once. Steps
  still executing in the other branches run again on resume, so give them
  idempotency keys.

Sleeps in several branches overlap, and a sleeping branch doesn't stop the
others: the run is suspended once none of them can go on. **In 0.1.0** a sleep
suspends the run at once, so there two parallel sleeps of an hour take two
hours.

Async workflows await async steps and may call sync steps directly (keep
those short: they run on the event loop's thread). Use `belaydb.sleep_async`
in async workflows and `belaydb.sleep` in sync ones; mixing them, or calling
an async step from a sync workflow, raises `TypeError`.

## Waiting for something outside

> `NotYet` is new and not released yet: it comes after 0.3.0.

To wait until a build is over or a file arrives, don't write a loop of a step and
a sleep. Every round would be saved, and all of them are read again whenever the
run goes on. Let **one step** say "not yet":

```python
@app.step(retry=belaydb.Retry(max_attempts=5))
def wait_for_build(build: str) -> str:
    state = ask_the_server(build)
    if state == "running":
        # Asked again in a minute, for up to three days.
        raise belaydb.NotYet(60, timeout=3 * 24 * 3600)
    return state
```

"Not yet" is not a failure. It uses up none of the five tries, which are left for a
server that doesn't answer, and it isn't an error in the log. After three days
the step fails with a `StepError` whose `error_type` is `"WaitTimeoutError"`.
Without `timeout` it asks for ever.

Only the number of tries and two times are saved meanwhile. The run uses no worker
between two tries, and in async workflows other branches go on. `belaydb show`
says how often the step has asked, and since when.

Up to 0.3.0, let the step raise an error of your own and retry it:
`retry=belaydb.Retry(3 * 24 * 60, initial_backoff=60, max_backoff=60)`.

If a workflow really has to loop for months, `belaydb.continue_as_new` (new in
0.3.0) starts it over with an empty history: see
[Workflows that run for months](long-running.md).

[`job_watcher.py`](https://github.com/rimRasen/belaydb/blob/main/sdk/python/examples/job_watcher.py)
is a complete program that waits like this: it watches the GitHub jobs of a commit.

## Testing with a manual clock

Pass a `ManualClock` to make all engine time (sleep deadlines, retry delays,
leases) move only when your test moves it:

```python
def test_order(tmp_path):
    clock = belaydb.ManualClock()
    app = belaydb.App(tmp_path / "t.db", clock=clock)
    # ... define workflows and steps on `app` ...
    handle = app.start(process_order, "o-1", 100)
    app.run_worker(until_idle=True)     # runs until the 1-hour sleep
    assert handle.status() == "pending"
    clock.advance(3600)
    app.run_worker(until_idle=True)     # wakes it and finishes
    assert handle.status() == "completed"
```

`clock.set(ms)` jumps to an absolute time (also backwards) and
`clock.now_ms()` reads it. A `ManualClock` belongs to one `App`.

## Watching it in production

The package installs a [`belaydb` command](cli.md) that lists runs, shows
their steps, cancels them and retries failed ones, also while workers run.

Workers log to the standard `logging` logger `"belaydb"`. Each record also
carries its facts as data. For logs that a machine reads, use the formatter
that comes with the package:

```python
import logging

handler = logging.StreamHandler()
handler.setFormatter(belaydb.JsonLogFormatter())
logging.basicConfig(level=logging.INFO, handlers=[handler])
```

```json
{"time": "2026-12-21T21:19:05.547Z", "level": "WARNING", "logger": "belaydb", "message": "run broken-1 failed (RuntimeError)", "event": "run_failed", "workflow_id": "broken-1", "workflow": "broken", "attempt": 1, "worker_id": "f03b9596a9f95cc4636e0ba8c521d203", "error_type": "RuntimeError"}
```

Inputs, results and error messages are never logged, only the class names of
errors. `belaydb show --payloads` shows the message. The events are listed in
section 6 of `sdk/python/API.md`.

## Durability settings

`App(path, synchronous="full")` is the default and the setting the
[guarantees](guarantees.md) assume. `synchronous="normal"` is faster but may
lose the last committed steps on power loss (not on a process crash); opening
an `App` with it emits a `belaydb.DurabilityWarning`. Databases on network
file systems are refused with `belaydb.StorageError`.

**Don't open the database with Python's `sqlite3` module in a process that
uses belaydb** (Linux and macOS; also not through SQLAlchemy, pandas and the
like). Two copies of SQLite in one process don't see each other's locks.

- With 0.1.0, a single read can lose what belaydb saves
  afterwards, or damage the file. **Upgrade.**
- Since 0.2.0, belaydb protects itself on Linux: a read next to
  it does no harm in our tests, apart from rare losses when we opened the file
  hundreds of times per second during constant writing. Writing with `sqlite3`
  is not protected against.
- On macOS it only notices that its log was deleted. Every call then raises
  `belaydb.DatabaseReplacedError`, and a worker ends with it. Work confirmed
  just before may be lost. Close the `App` or restart the process.

Use the `belaydb` command or a separate process to look into the file, and
use `app.query()` and [transaction steps](transactions.md) for your own tables.

## Errors

Every public error derives from `belaydb.BelayError`: `StorageError`,
`NotFoundError`, `AlreadyFinishedError`, `WorkflowConflictError`,
`WorkflowFailedError`, `WorkflowCancelledError`, `StepError`,
`DivergenceError`, `NotInWorkflowError` (sleep outside a workflow),
`NotInStepError` (`idempotency_key()` outside a step), `NotFailedError`
(`retry()` of a run that has not failed), `PayloadTooLargeError`,
`SqlError` (your own SQL) and `LeaseLostError`.

## Current limitations

- No custom serializers: arguments and results are JSON.
- Calling one workflow function directly from another runs it inline as plain
  code; it is not a child workflow (`belaydb.start_child` starts one).
- Timeouts only on `async def` steps.
- Exactly-once effects in external systems are not something any engine can
  promise; use `belaydb.idempotency_key()`.
- The API may change before 1.0.
