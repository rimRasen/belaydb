# Progress

What to do next. Finished work moves to `progress/` (M0 to M5 and the 2026-12-21 review: [`progress/done-M0-M5.md`](progress/done-M0-M5.md); M6 onward: [`progress/done-M6.md`](progress/done-M6.md)). Decisions: index in [`DECISIONS.md`](DECISIONS.md). Milestones: PLAN §10.

## State
- M0 to M7 are done. **0.1.0 is published** (2026-12-21, tag `v0.1.0`, commit `61f44ad`): PyPI (7 wheels, sdist), crates.io (3 crates), GitHub release.
- Workspace: 90 Rust tests (plus 2 power-loss tests that run in CI) and 209 Python tests (the fork test runs on Linux and macOS only); a nightly workflow runs the randomized tests with many more cases; fmt and clippy `-D warnings` clean.

## Next (in order)
1. **M8, in progress (2026-12-22).** Design: D135 to D147. Order, one commit each: messages in the engine (v6, with model test and simulator), children (v7), queues (v8), Python SDK and CLI, crash and power-loss tests, docs. Done so far: the design; engine code and scenario tests for all three (`crates/belaydb-core/src/engine/{messages,waits,children,queues}.rs`, `tests/{messages,children,queues}.rs`); one new simulator with an exact reference for all of M8 (`crates/belaydb-sim/src/flows/`, D148). Still to do: upgrade test from a real 0.1.0 database; Python API (contract written: `sdk/python/api/s12-s14-…`; native bindings and `_waits.py` written, not built yet; `_waits.py` needs from `_runtime.py`: the encoding constants, `workflow_def(fn, caller)`, `Branch.working()` (counts running steps), and on `RunContext` `tasks`, `waiting`, `parking`, `ask_now`, `nothing_can_go_on()` (D151); then `_worker.py` (register the main task), `_app.py` (`send`, `queue`, `queue=`), `_errors.py` (`WaitTimeoutError`), `__init__.py`, `.pyi`, tests; parts: `send`, `recv`, children, queues; in async workflows, park only when no branch can go on), CLI (waiting steps, unread messages, queues); crash and power-loss tests; docs, changelog.
2. **G5**, transactional steps (D127), and the other v0.2 parts (PLAN §10).
3. **M3 follow-ups:** torn-write faults; power cut during open.
4. **`belaydb doctor`** (assumption A1, D120): hints about disks that lie about fsync. Decide first what it can honestly claim.
5. **Small engine follow-ups (D124):** `Engine.close()`, name filter on `claim`.

## To investigate
- Crash-loop throughput falls as restarts accumulate; check `Store::open` time and WAL size across restarts (ties to WAL checkpointing, PLAN §5.7).
- Group commit batches are about half the thread count (D63). Consider a bounded wait once latency targets exist.
- FULL commit cost on this machine varies 0.6-2 ms between runs (D63).

## Needs the owner
- Before the next release: a trusted publisher for each of the three crates on crates.io (`RELEASING.md`, "The first release", step 6), if not done yet. Optional: GitHub Pages for the docs site.
- The go-ahead for every further release.
- A formal trademark search for the name, if wanted. Only registries and the web were searched.
