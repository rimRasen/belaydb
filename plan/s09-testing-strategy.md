# Plan: Testing strategy

Index: [`PLAN.md`](../PLAN.md).

## 9. Correctness and testing strategy (the differentiator)

Build the test harness **before** most features. Order matters: a simulator added late never fits.

1. **Unit and property tests** (`proptest`): state-machine transitions, lease logic, timer ordering.
2. **Model-based testing:** a tiny in-memory reference model of the guarantees; random operation sequences run against both the model and the real engine; any difference is a bug.
3. **Deterministic simulator:** fake clock, seeded scheduler, simulated workers that crash at random points; every failure prints a seed that reproduces it exactly. Runs thousands of seeds per CI job, millions nightly.
4. **Fault-injecting SQLite VFS:** SQLite lets you plug in a custom file layer (VFS). Ours records writes and, on a simulated power cut, keeps only data that was fsynced (and optionally tears partial writes). This tests G1/G3 for real against SQLite itself. Cross-check with **LazyFS** (a FUSE file system built for exactly this kind of testing).
5. **Real-process crash loops:** spawn workers, `SIGKILL` (Windows: `TerminateProcess`) at random times, restart, verify invariants with a history checker.
6. **History checker:** every test run logs operations; a checker verifies G2–G10 (no step re-executed after its checkpoint, single terminal state, no lost messages).
7. **Fuzzing** (`cargo-fuzz`): the FFI boundary and payload decoding.
8. **Optional formal model:** TLA+ or P spec of the lease/recovery protocol, model-checked. Small, high learning value, strong portfolio piece.
9. **Cross-platform CI:** Linux, macOS, Windows (Windows file locking differs and must be covered).
10. **Benchmarks:** steps/second with `synchronous=FULL` vs `NORMAL`, latency percentiles, group-commit effect; publish hardware and method, and compare fairly with DBOS-on-SQLite.

Deliverable: a public **correctness report** (method, faults injected, bugs found and fixed, known limits). This is the main adoption and portfolio asset.
