# Progress

Decisions are logged in `DECISIONS.md` (agents' full entries in `decisions/`). Milestones are in `PLAN.md` §10.

## Done
- **M0 Foundations.** Named **belaydb**; public repo https://github.com/rimRasen/belaydb. CI green on Linux/macOS/Windows, Rust 1.89 (MSRV) and stable, cargo-deny, Python wheels (3.11 and latest), docs.
- **M1 Storage layer.** Writer thread with group commit, savepoints, migrations, refusals.
- **M2 Core state machine.** `Engine` with lease fencing; model-based property test.
- **M3 part 1: seeded simulator.** `belaydb-sim::workload` with crashing workers, clock jumps, cancellation; checks G3/G6/G7/G10 and liveness. 1,000 seeds pass.
- **M3 part 2: power-loss testing.** LazyFS in CI (`power-loss` workflow): 93,169 acknowledged writes survived 100 simulated power cuts with `synchronous=FULL`; negative control with `NORMAL` lost writes in 29/30 cuts. Results and limits in `docs/src/correctness.md`. **M3 complete.**
- **Agent work, merged:** crash-loop harness (`belaydb-crashtest`), docs site (`docs/`), Python packaging scaffold (`sdk/python`), storage benchmarks (`crates/belaydb-bench`, `bench/README.md`).
- Workspace: 45 Rust tests + 4 Python tests; fmt and clippy `-D warnings` clean.

## Next (in order)
1. **M4 Timers and retries**: durable sleep API (timers table already exists), retry with backoff + jitter, per-step timeouts, G8 tests (decide long-overdue timer handling first).
2. **M5 Python SDK API** on top of the packaging scaffold.
3. **M3 follow-ups** (smaller, from the correctness report's "not covered" list): torn-write faults with LazyFS `torn-op`/`torn-seq`; power cut during open (shorter minimum run time); fsync the parent directory when creating a new database file, with a test that shows the need.

## To investigate
- Crash-loop throughput falls as restarts accumulate; check `Store::open` time and WAL size across restarts (ties to WAL checkpointing, PLAN §5.7).
- Group commit batches are about half the thread count (D63). Consider a bounded wait once latency targets exist.
- FULL commit cost on this machine varies 0.6-2 ms between runs (D63).

## Needs the owner
- Nothing pending.

## Open questions
- G8: handling of long-overdue timers after an outage. G5 in v0.1 or v0.2.
