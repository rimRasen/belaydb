# Decisions: Agent work, simulator (M3), benchmarks

Index and rules: [`DECISIONS.md`](../DECISIONS.md).

## Made by the parallel agents (2026-12-19), reviewed and merged by the lead

Full entries, with reasons and rejected options, are in `decisions/`: `agent-C-crash-loop.md` (C1-C11), `agent-DOC-docs-site.md` (DOC1-DOC12), `agent-PY-python-packaging.md` (PY1-PY10), `agent-B-benchmarks.md`. The ones that matter most:

**D45 (C2, C4). Crash test counts only writes the process acknowledged** (printed after `Store::write` returned), and each restart uses a fresh id range so committed-but-unacknowledged rows never collide.

**D46 (C6, C9). The crash test proves durability under process kill only, not power loss.** A kill keeps the OS cache, so it would pass even with `synchronous=NORMAL`. Proving fsync behaviour needs the planned fault-injecting file layer (M3).

**D47 (PY1, PY3). Python bindings: PyO3 0.30 with the stable ABI (one wheel per OS covers CPython 3.9+), built with maturin.** Package name `engine` is a placeholder and is very likely taken on PyPI; it must change before any publish.

**D48 (PY6). The Python crate has no Rust test binary;** it is tested from Python (pytest) against the built wheel.

**D49 (DOC2, DOC6). The docs include the guarantees spec verbatim (one source of truth) and describe storage from the code, not from the plan.**

**D50 (DOC8). Security reports go through GitHub private advisories.** Code of Conduct adopts Contributor Covenant 2.1 by reference; its contact email is a placeholder for you to fill.

**D51. Merge process.** Each agent worked in its own worktree on `agent/*`; the lead reviewed the diff, merged with `--no-ff`, resolved the one expected conflict (two new workspace members), and re-ran fmt, clippy and the full test suite on the merged result before committing.

**D52. Worktrees live at short paths (`%TEMP%\eng-wt\*`).** The app's automatic worktrees failed because this session's folder path is too long for git on Windows.

**D53. Async model settled: the core is synchronous.** Engine calls block until their transaction commits; SDKs provide async APIs by running core calls off the event loop. Rejected: an async (tokio) core, which would force a runtime on every user and complicate the bindings.

## Simulator, M3 part 1 (2026-12-19)

**D54. The simulator is single-threaded and fully seed-driven.** One thread picks every action from the seeded generator, so a seed replays the exact sequence of engine calls; a test runs the same seed twice and compares trace hashes. Real concurrency is covered separately by the storage property test and the crash-loop harness.

**D55. Faults simulated: worker crashes (including after a step's side effect but before its checkpoint), clock jumps, lease expiry, cancellation.** Power loss is not simulated yet (needs the fault-injecting file layer, M3 part 2).

**D56. The simulator runs SQLite with `synchronous=NORMAL`.** It tests logic, not disk durability, and per-commit fsync would make thousands of seeds too slow. Disk durability is the job of the crash loop (process kill) and the planned power-loss tests.

**D57. A simulated "external system" counts side effects per idempotency key.** Duplicates are allowed (G4) and counted; a duplicate after the step was recorded is a G3 violation.

**D58. Every simulation must actually exercise its faults.** The test fails if a batch of seeds produced no crashes, no duplicate effects or no fenced writes, so it can't pass by testing nothing.

**D59. Default 40 seeds per `cargo test` (about 2 s); `SIM_SEEDS`, `SIM_FIRST_SEED`, `SIM_SEED` for longer runs or replay.** 1,000 seeds pass locally (203,000 engine calls, 11,605 crashes, 8,409 fenced writes, no violations).

**D60. First simulator failure was a harness bug, not an engine bug.** Seed 26: the "fault-free" drain phase still injected crashes and never let the dead worker's lease expire. Fixed in the harness.

## Benchmarks (2026-12-19, merged from agent/bench)

**D61 (B2). criterion 0.7, not 0.8.** 0.8 needs Rust 1.86 and would break the MSRV 1.85 CI job.

**D62. Raw benchmark logs are committed** (`bench/results/`) and every number in `bench/README.md` comes from them. No comparison with other engines yet; a fair one needs the SDK step API.

**D63. Findings recorded, no code change yet:**
- Group commit works: 16 threads with `synchronous=FULL` go from about 500 to about 3,500 writes/s when batching is on (6.6-7.6×).
- Batches come out at about half the thread count, because the writer never waits (D20) and callers rejoin the queue only after their batch commits, so they split into two alternating groups. A tiny bounded wait could double batch size; deferred until we have latency targets, since it trades latency for throughput.
- On this Windows machine one FULL commit costs either ~0.6 ms or ~2 ms, varying between runs for unknown reasons. Treat FULL numbers from here as accurate to about 3×.
