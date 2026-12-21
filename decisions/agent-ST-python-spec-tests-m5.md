# Decisions: Python SDK acceptance tests from the spec (M5, 2026-12-19)

Written by Claude in worktree `agent/py-spec`, from `sdk/python/API.md` alone,
while the SDK was implemented in parallel elsewhere. None of these tests has
run against the SDK yet: here they collect (116 new test cases) and fail with
`AttributeError` on the missing SDK symbols, as expected. To be merged into
DECISIONS.md by the lead.

## What is tested and why

**ST1. Black-box tests of the public `belaydb` package, one file per API.md
area, test names prefixed with the section** (`test_s3_...`):

| File | Sections | Tests |
|---|---|---|
| `tests/test_api_definitions.py` | 3 (decorators, names, step identity, memoization, JSON, retry, timeout, workflow result) | 32 |
| `tests/test_api_runs.py` | 4 (start, G2, handles, cancel, history) | 17 |
| `tests/test_api_sleep.py` | 5 (sleep, G8, suspension) | 10 |
| `tests/test_api_worker.py` | 6 (until_idle, stop, cancel in flight, divergence, concurrency, logging) | 10 |
| `tests/test_api_async.py` | 7 (async workflows and steps, mixing rules) | 14 |
| `tests/test_api_app_errors.py` | 2 (App), 8 (errors, 11 parametrized), 9 (ManualClock), 10 (idempotency key) | 22 functions, 32 cases |
| `tests/test_crash_recovery.py` + `crash_worker.py` | G1, G3, G4 with real processes | 1 |

Why black-box: the point is to find places where the implementation and the
contract disagree. Each disagreement is either an SDK bug or a spec
ambiguity; both should be fixed on purpose (API.md's own rule).

**ST2. Engine time via `ManualClock` everywhere except the crash test.**
Sleeps and retry delays are driven with `clock.advance` + `run_worker(
until_idle=True, poll_interval=0.01)`, so the suite does not wait in real
time. Only `result(timeout=...)`, the stop-event test, async-step timeouts
(0.05 s) and the crash test use real time, as section 9 says they must.

**ST3. Executions are counted with closures/dicts inside each test**, not
module globals: each test defines its own `App`, workflows and steps, so
names (`__qualname__` includes the test name) never collide between tests and
the module imports even without the SDK.

**ST4. Retry timing is checked at both bounds of "equal jitter" (D82)**:
a first delay of `initial_backoff=10` does not fire at +4.9 s and always
fires by +10 s; with `max_backoff=2`, each 2 s advance yields exactly one more
attempt (cap respected).

**ST5. Crash test design.** A child process (`crash_worker.py`) starts run
`crash-run` idempotently and runs a worker with `lease_seconds=1.0` (so a
killed worker's lease expires quickly). Steps s0..s4 append `<step> <pid>`
to a log, fsynced, *before* returning; two 0.2 s durable sleeps sit between
them. The parent kills the child with `Popen.kill()` after a seeded random
0.1–1.5 s, up to 12 times or 15 s, then lets a last worker finish. After each
kill (no child alive) it snapshots the recorded steps and log counts.
Assertions: the run completes with the expected result; `history()` holds
each step's expected value in index order; G3: a step recorded at snapshot k
has the same log count at the end as at k; a G4 bound: a step's executions
≤ 1 + number of kills that happened while it was still unrecorded. The seed
is printed and in every assertion message (`BELAYDB_CRASH_SEED` reproduces).

**ST6. Examples and docs** (`sdk/python/examples/order_flow.py`,
`async_agent.py`, `docs/src/python.md`) follow API.md only. The examples run
a worker in a thread with a `stop` event and `handle.result(timeout=30)`,
because with the real clock `until_idle=True` returns while a sleep is still
pending. They are unrun until the SDK is merged.

## Spec ambiguities, and the reading each test assumes

1. **`StepError.error_type` / `.message` and history `{"type", "message"}`
   of a failed step.** Section 3 defines `{"type": __name__, "message":
   str(exc)}` only for a failed *workflow*. Assumed the same for steps:
   `error_type == type(exc).__name__`, `message == str(exc)` of the **last**
   failed attempt. (definitions: give_up, default_no_retry, failed_step_in_history)
2. **Uncaught `StepError` in a workflow** fails the run with
   `error_type == "StepError"` (follows from section 3's workflow rule).
3. **Non-JSON step result** raises `TypeError` into the workflow at the step
   call (not a `StepError`, no retry). Whether a failure is recorded is
   unspecified; the test only checks the exception type.
4. **Non-JSON workflow args**: assumed nothing is recorded, so
   `app.handle(id).status()` then raises `NotFoundError`.
5. **`NotFoundError` from `cancel()` and `history()` on an unknown id.**
   Section 4 says it only for `status()`; the error table says "Unknown
   workflow id" generally. Assumed for all three. `app.handle(id)` itself is
   assumed **not** to raise for an unknown id.
6. **History entry of a sleep**: `value == {"sleep_until_ms": now_ms +
   seconds*1000}` (exact, since the clock is manual; 1.5 s → +1500 ms). Its
   `ok` and `name` are unspecified and not asserted; `sleep(0)` records
   `sleep_until_ms == now`.
7. **`sleep_async` in a sync workflow**: the spec says `TypeError`, but if
   `sleep_async` is an `async def` it cannot raise until awaited, and a sync
   workflow cannot await. The test accepts a `TypeError` either from the call
   or from driving the awaitable with `asyncio.run` in the workflow thread.
8. **Async step called outside a workflow** returns an awaitable that runs
   the function plainly (`asyncio.run(step(x))`), with no JSON round-trip
   (tuple stays tuple); same for sync steps (section 3, "runs the function
   directly").
9. **Retry validation**: tested only clearly invalid values (`max_attempts`
   0 or negative, negative backoffs). `max_backoff < initial_backoff` and
   zero backoffs are not tested: the spec does not say whether they are valid.
10. **Default workflow name collision**: two functions with the same
    `__qualname__` decorated with `@app.workflow()` raise `ValueError` (same
    rule as explicit names).
11. **`DurabilityWarning` "once, at open"**: asserted at least one at open
    with `synchronous="normal"`, none afterwards during use, and none with
    `"full"`. Not asserted: exactly one (the engine may report several).
12. **Two Apps on one file**: each `App` registers the workflow under the
    same name with different code; whichever App's worker claims the run
    runs its own code. What a worker does with a run whose workflow name it
    has not registered is **unspecified** (skip? fail the run? leave it
    claimed?). No test depends on it, but it needs a decision: a mixed
    deployment would hit it.
13. **Async concurrency on one loop**: two async runs that wait for each
    other both finish within one `until_idle` pass (the worker interleaves
    up to `concurrency` async runs on its loop). Same for sync runs on the
    thread pool with `concurrency=2`.
14. **Cancel while a step is executing**: the in-flight step's result is not
    recorded (history stays empty), the next step never runs, status is
    `cancelled`, and `until_idle` returns.
15. **Workflow body replay count**: after one sleep the body has run exactly
    twice (one execution per claim). A stricter reading than "replays";
    an SDK that re-executes for another reason would fail it.
16. **Crash test G4 bound**: assumes one process executes a given step at
    most once before its record lands (true unless the process loses its
    lease while alive, which a 1 s lease renewed every 0.33 s should avoid).
    If it flakes, check lease renewal before loosening it.
17. **Logging of payloads**: tested by running a workflow whose input,
    step result and errors contain a marker string with the `belaydb` logger
    at DEBUG, and checking no log record's message, args or exception text
    contains it. Exception text in logs counts as payload (the error message
    is user data).

## Not tested (unverifiable black-box or out of scope)

- `KeyboardInterrupt`/`SystemExit` inside a step inside a workflow: the spec
  says they are not step failures, but not what the worker then does.
- Lease renewal every `lease_seconds / 3` and abandoning a run on lease loss
  (needs two workers racing on one run with controlled real time).
- Storage errors being logged and the run abandoned; network-path refusal.
- `@app.workflow` without parentheses (the spec says "always" but not what
  happens otherwise).
- Section 11's inline call of one workflow from another.

## Finding for the lead

`tests/test_smoke.py::test_reexports_are_the_native_functions` asserts
`set(belaydb.__all__) == {"sqlite_version", "version"}`. Any SDK that exports
the API.md names will fail it; it must be updated when the SDK lands.
