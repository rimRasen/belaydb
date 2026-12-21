# Decisions: Python SDK, M5 (2026-12-19)

The pure-Python layer over `belaydb._native`, built to `sdk/python/API.md`
(including the lead's clarifications of commit cb27ac5, relayed to this
agent). Decided by the SDK agent; to be merged into DECISIONS.md by the lead.

Modules: `_errors.py` (exceptions), `_runtime.py` (run context, steps, sleep,
idempotency key), `_app.py` (`App`, decorators, `WorkflowHandle`,
`StepRecord`), `_worker.py` (the worker), `__init__.py` (re-exports).

**PS1. Run state in `ContextVar`s.** `_run_var` holds the `RunContext`
(lease, next step position, flags); `_step_var` holds (workflow id, index)
while a step function runs. Context variables are per thread and per asyncio
task, so one mechanism serves sync runs (pool threads, each run started in a
fresh `contextvars.Context()`) and async runs (one task each). Rejected:
`threading.local` (wrong for asyncio), passing a context argument (changes
user signatures).

**PS2. Internal interrupts derive from `BaseException`:** `_Suspended`,
`_Abandoned`, `_Diverged`. User `except Exception` cannot swallow them.
In addition the `RunContext` remembers the most serious interrupt it raised
(diverged > abandoned > suspended), and the worker decides the run's fate from
that, not from what the workflow finally raised or returned. So even a bare
`except:` that swallows a divergence cannot make the run complete, and after
any interrupt every further engine call from workflow code raises again
(`ctx.dead`): no writes after suspension/abandonment, also from `finally:`
blocks. `asyncio.TaskGroup` wraps child exceptions in groups; the worker looks
inside `BaseExceptionGroup`s too.

**PS3. Engine errors inside a run never reach workflow code as ordinary
exceptions.** `LeaseLostError` → abandon; `DivergenceError` → `_Diverged`
(run completed as failed, type `"DivergenceError"`); `StorageError` → logged,
abandoned (lease expiry retries it); any other `BelayError` → logged,
abandoned. Reason: if workflow code could catch these with `except
Exception`, it would continue at wrong step positions or without a lease.

**PS4. Step positions are taken at call time.** For async steps the wrapper
is a plain function that allocates the position and returns the coroutine,
so `asyncio.gather(a(), b())` gets positions in call order,
deterministically, and a sync workflow calling an async step gets
`TypeError` at the call instead of a silently un-awaited coroutine.
`inspect.markcoroutinefunction` (3.12+) marks the wrapper so
`iscoroutinefunction` stays true. Outside a workflow it returns the plain
function's coroutine (clarification 7).

**PS5. Step calls nested inside a step run as plain calls** (no position,
no durability), like calls outside a workflow; `belaydb.sleep` inside a step
raises `NotInWorkflowError` (which, raised in a step, is a step failure).
API.md doesn't cover nesting; this keeps step identity a property of
workflow code only.

**PS6. Recorded step failures carry `attempts`.** The payload is
`{"type", "message", "attempts"}`; `attempts` is `max_attempts` of the
policy, which equals the engine's count whenever the policy did not change
between executions (the engine gives up exactly when failures reach
`max_attempts`). `history()` strips it, showing `{"type", "message"}`. On the
first give-up `StepError.attempts` is the engine's exact count. Needed
because `lookup_step` does not return the attempt count (native gap N1).
Rejected: in-memory counts (lost across processes).

**PS7. Sleep durations and backoffs round up to whole ms,** so a sleep is
never shorter than asked. The sleep step's name is `belaydb.sleep`. A
recorded `belaydb.sleep` checkpoint found where a user step is called is a
divergence even if a user step had the same name (checked by encoding).

**PS8. Worker structure.** Claimer loop in the caller's thread; a
`ThreadPoolExecutor(concurrency)` for sync runs (created lazily); one asyncio
loop in its own thread for async runs (created lazily); one renewal thread
renewing every `lease_seconds / 3` (real time) and setting the run's
`abandoned` event on `LeaseLostError`/`NotFoundError`. Engine calls from async
code go through `asyncio.to_thread`. Sync steps called by async workflows run
inline on the loop thread, engine calls included (API.md 7 says so).

**PS9. Idle wait** = `min(poll_interval, next_wake_at - engine.now_ms())`,
waited in real time, floored at 5 ms so a due-but-unclaimable run cannot make
the loop spin, and interrupted early when one of this worker's runs finishes.
With a `stop` event the wait is sliced into 50 ms pieces to notice `stop`.
`until_idle` returns when a claim dispatched nothing, nothing executes, and
`next_wake_at` is None or after engine now.

**PS10. `stop` is graceful at step boundaries.** After `stop` is set, a step
that is already executing finishes and is recorded; the next step that would
have to execute (not replayed) instead abandons the run and the worker
releases its lease, so another worker continues at once. Steps are checked
against the `stop` event directly, not only after the claim loop notices it.
Rejected: waiting for whole runs to finish (unbounded for long workflows);
abandoning in-flight steps (wastes finished work, forces re-execution).

**PS11. Unregistered workflow names** (clarification 5): the lease is
released at once, a warning is logged once per name per `App`, and the run
id goes in a skip set shared by all workers of that `App`. Because the
engine's `claim` cannot exclude ids (native gap N3), the worker asks for
`free + len(skip set)` leases and hands skipped runs (and any surplus)
straight back, so older foreign runs can't starve this App's runs. Those
skipped runs are still claimed-and-released on each poll (their `attempt`
counter grows); the worker never executes them.

**PS12. A non-JSON workflow result fails the run** with type `TypeError`
(API.md says what happens for step results and start args, not workflow
results). Undecodable or non-`json` workflow input fails the run likewise.

**PS13. A `BaseException` that is not an `Exception` escaping a run**
(KeyboardInterrupt, SystemExit, a stray CancelledError) is not a failure: the
run's lease is released and the run left pending.

**PS14. `App.close()` drops the engine reference** (native gap N2: no
`Engine.close`), after which every `App`/handle call raises `BelayError`. A
worker still running keeps its own reference until it returns.

**PS15. Logging** (logger `belaydb`): workflow ids, workflow/step names,
exception class names, and engine error messages (which contain ids, never
payloads). Never inputs, results, or the message text of user exceptions
(clarification 6). A test checks a secret input that is also raised as an
error message does not appear in DEBUG logs.

**PS16. `tests/test_smoke.py` changed (lead's instruction):** `__all__` now
lists the whole public API; the smoke test asserts `version` and
`sqlite_version` are in it and are the native functions, and that every name
in `__all__` exists.

## Native layer gaps (worked around in Python)

- **N1.** `lookup_step` / `history` don't return a step's attempt count, so a
  replayed `StepError.attempts` comes from the payload (PS6).
- **N2.** No `Engine.close()`; `App.close()` drops the reference (PS14).
- **N3.** `claim` has no way to exclude workflow ids or names; skipped runs
  are claimed and released again each poll (PS11). A `claim(names=...)`
  filter would make PS11 exact.

## Spec questions (interpreted, spec not edited)

- **Q1.** Nested step calls (a step calling a step): unspecified; plain calls
  (PS5).
- **Q2.** Non-JSON workflow *result*: unspecified; run fails with `TypeError`
  (PS12).
- **Q3.** `StepError.attempts` on replay can't be exact without engine help
  (N1); exact unless `max_attempts` changed between executions.
- **Q4.** "never claim it again in this worker process" (clarification 5) is
  impossible with the current `claim`; implemented as "never execute it, and
  release at once" (PS11).
- **Q5.** Concurrent async branches (`gather`): when one branch suspends,
  the workflow unwinds but sibling tasks keep running in the background until
  their next engine call, which fails (no writes). Their unfinished steps run
  again on resume (allowed by G4). Whether the SDK should cancel siblings is
  open; also, whether the engine permits recording step N+1 before N (D44)
  matters here — it worked in tests.
- **Q6.** Timeout message: a `wait_for` timeout has an empty message; the SDK
  records `"step '<name>' timed out after <t> s"` with type `TimeoutError`.
- **Q7.** `app.start` accepts any function decorated by `@app.workflow()` of
  *any* `App` (uses its name); executing it needs the worker's `App` to define
  that name.
