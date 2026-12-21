# Finished work: M0 to M5 and the 2026-12-21 review

Current state and next task: [`PROGRESS.md`](../PROGRESS.md).

- **M0 Foundations.** Named **belaydb**; public repo https://github.com/rimRasen/belaydb. CI green on Linux/macOS/Windows, Rust 1.89 (MSRV) and stable, cargo-deny, Python wheels (3.11 and latest), docs.
- **M1 Storage layer.** Writer thread with group commit, savepoints, migrations, refusals.
- **M2 Core state machine.** `Engine` with lease fencing; model-based property test.
- **M3 part 1: seeded simulator.** `belaydb-sim::workload` with crashing workers, clock jumps, cancellation; checks G3/G6/G7/G10 and liveness. 1,000 seeds pass.
- **M3 part 2: power-loss testing.** LazyFS in CI (`power-loss` workflow): 93,169 acknowledged writes survived 100 simulated power cuts with `synchronous=FULL`; negative control with `NORMAL` lost writes in 29/30 cuts. Results and limits in `docs/src/correctness.md`. **M3 complete.**
- **M4 Timers and retries.** Durable sleep, retries with durable budgets and jittered backoff, `next_wake_at`; schema v2. Model test (2,000 cases) and simulator (2 × 1,000 seeds, incl. backward clock jumps) find no violations; both shown to catch planted bugs. Per-step timeouts moved to the SDK (D84). **M4 complete.**
- **M5 Python SDK.** `belaydb` package: `App`, `@app.workflow()`, `@app.step(retry=, timeout=)`, durable `sleep`/`sleep_async`, worker with lease renewal (threads + asyncio), handles, `ManualClock` for tests, errors; spec in `sdk/python/API.md`. 162 Python tests incl. 116 independent acceptance tests and a real-process crash test; 2 runnable examples; docs page `docs/src/python.md`. **M5 complete.**
- **Agent work, merged:** crash-loop harness (`belaydb-crashtest`), docs site (`docs/`), Python packaging scaffold (`sdk/python`), storage benchmarks (`crates/belaydb-bench`, `bench/README.md`).
- **Review fixes (2026-12-21).** Parallel async branches number their own steps (schema v3, D101); the worker renews every execution's lease (D100).
- **Other review findings (2026-12-21), all fixed (D104-D113).** Refused databases stay untouched; recovery limit; retry of failed runs; 2 MiB payload limit; claim and `next_wake_at` no longer scan (schema v4); divergence found before a wrong step runs and when steps are dropped; fork detection; WAL size limit; worker survives read errors and doesn't busy-poll; input-mismatch warning; crash and power-loss tests drive the engine's own calls; corrupted-database test; nightly workflow. G3, G4, G7 and G10 reworded to say exactly what holds.
