# Progress

Decisions are logged in `DECISIONS.md` (agents' full entries in `decisions/`). Milestones are in `PLAN.md` §10.

## Done
- **M0 Foundations.** Open items need the owner: GitHub repo + push (CI has never run), project name.
- **M1 Storage layer.** Writer thread with group commit, savepoints, migrations, refusals.
- **M2 Core state machine.** `Engine` with lease fencing; model-based property test.
- **M3 part 1: seeded simulator.** `belaydb-sim::workload` with crashing workers, clock jumps, cancellation; checks G3/G6/G7/G10 and liveness. 1,000 seeds pass.
- **Agent work, merged:** crash-loop harness (`belaydb-crashtest`), docs site (`docs/`), Python packaging scaffold (`sdk/python`), storage benchmarks (`crates/belaydb-bench`, `bench/README.md`).
- Workspace: 45 Rust tests + 4 Python tests; fmt and clippy `-D warnings` clean.

## Next (in order)
1. **M3 part 2: power-loss testing.** Either a fault-injecting SQLite VFS (needs `unsafe` with a written justification, D-entry required) or LazyFS on Linux CI. Recommendation: LazyFS first (no unsafe, tests the real OS path), VFS later for Windows/macOS.
2. **M4 Timers and retries**: durable sleep API (timers table already exists), retry with backoff + jitter, per-step timeouts, G8 tests.
3. **M5 Python SDK API** on top of the packaging scaffold.

## To investigate
- Crash-loop throughput falls as restarts accumulate; check `Store::open` time and WAL size across restarts (ties to WAL checkpointing, PLAN §5.7).
- Group commit batches are about half the thread count (D63). Consider a bounded wait once latency targets exist.
- FULL commit cost on this machine varies 0.6-2 ms between runs (D63).
- None of the GitHub workflows has run; `cargo deny check` not run locally; MSRV 1.85 build not run locally.

## Needs the owner
- Project name (PyPI name `engine` is very likely taken).
- GitHub repository to push to.
- Contact email for `CODE_OF_CONDUCT.md`.

## Open questions
- G8: handling of long-overdue timers after an outage. G5 in v0.1 or v0.2.
