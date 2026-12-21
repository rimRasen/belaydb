# Decisions: Python SDK (M5)

Index and rules: [`DECISIONS.md`](../DECISIONS.md).

## Python SDK, M5 (2026-12-19)

**D88. Contract first: `sdk/python/API.md` is the written spec of the public Python API,** committed before any SDK code. The SDK must behave as written; changing behaviour means changing the spec on purpose.

**D89. Built by two agents that never see each other's work:** one implements the SDK from the spec, the other writes black-box acceptance tests, a real-process crash test, examples and the docs page from the same spec. Their tests run against the implementation only after both finish, so a failure exposes either an SDK bug or an ambiguous spec. Rejected: one author writing both (tests would share the implementation's blind spots).

**D90. Native layer is thin and explicit (`belaydb._native`).** It exposes the engine nearly 1:1, with payloads as bytes plus an encoding tag, a `ManualClock` for tests, and Python exception classes per engine error (`LeaseLostError`, `DivergenceError`, ...). Every engine call releases the GIL, so a slow fsync never stalls other Python threads. Engine `InvalidArgument` maps to Python's `ValueError`. All SDK behaviour (decorators, replay, workers) lives in Python, where it's easier to read and change.

**D91. Step identity is (call position, name), counting `sleep` calls too.** Results are returned decoded from JSON even on the first run, so the first run and every replay see the same value (a tuple becomes a list both times).

**D92. Suspension unwinds workflow code with an internal `BaseException`,** so user code's `except Exception` can't swallow a sleep or retry. A bare `except:` would; that's documented, not enforced.

**D93. Step timeouts only on `async def` steps;** on a plain `def` step `timeout=` is a `TypeError` at decoration. Python can't interrupt a thread, and a "timeout" that lets the function keep running would hide side effects. (Implements D84 for Python.)

**D94. A divergence fails the run** (type `DivergenceError`) instead of retrying it forever. The run can't make progress with the deployed code; workflow versioning (M12) is the proper fix. Rejected: leaving it pending (endless re-claims every lease period, invisible to `result()`).

**D95. Default retry policy is "no retry".** Retrying external side effects should be a decision, not a surprise; `belaydb.Retry(...)` opts in.

**D96. The two-author check worked: 116 acceptance tests written only from the spec passed against an SDK written only from the spec, on the first run** (162 Python tests in all, stable across 6 runs; crash-recovery test passed with 20 seeds and 31 real process kills). Before merging, the test author's list of 17 ambiguities was used to tighten `API.md` (error shape, uncaught `StepError`, non-JSON results, `handle()` never raising, sleep history entries, unregistered workflows, what counts as a payload in logs), and the SDK author was sent those clarifications mid-work.

**D97. Unregistered workflows are released, not failed.** A worker that claims a run it has no code for gives the lease back and remembers to skip it, so another deployment that has the code can run it. Known cost (from the SDK author, gap N3): `claim` can't filter by name, so skipped runs are re-claimed and released on each poll, which bumps their attempt counter. A name filter on `claim` is a follow-up.

**D98. Choices the SDK author made beyond the spec, accepted:** step positions are taken at call time (so `asyncio.gather` is deterministic); once a run is interrupted every later engine call from it raises again, so even a bare `except:` can't resurrect it; engine errors never surface as ordinary exceptions in workflow code; `stop` is graceful at step boundaries; a non-JSON workflow result fails the run with `TypeError`; sleeps and backoffs round up to whole milliseconds. Full list: `decisions/agent-PS-python-sdk-m5.md` (PS1-PS16).

**D99. Native-layer gaps to close (from the SDK author):** N1 `lookup_step`/`history` don't return a step's attempt count (the SDK stores it in the failure payload as a workaround); N2 no explicit `Engine.close()`; N3 no name filter on `claim`. None blocks v0.1; all three are small Rust changes.
