# Decisions: real-process crash-loop harness (`crates/belaydb-crashtest`)

PLAN.md §9 item 5. Decided by Claude (crashtest agent) on 2026-12-19 under the standing instruction to keep working without asking. Each entry: what, why, what was rejected.

**C1. Separate crate `belaydb-crashtest` with a `crash-writer` binary and one integration test.** The test needs a real child process to kill, and `env!("CARGO_BIN_EXE_crash-writer")` only exists for binaries of the same package. Rejected: putting the binary in `belaydb-storage` (adds a binary to a library crate users depend on), or in `belaydb-cli` (that is the operator tool, not a test fixture).

**C2. Only acknowledged ids count, and only complete lines.** The writer prints an id strictly after `Store::write` returned `Ok`, as one write of `"w{n}\n"` under the stdout lock, then flushes. The parent counts a line only if it ends in `\n`; a line cut by the kill was never acknowledged. Rows committed but not yet printed may or may not exist; the test ignores them. This is exactly the G1/G3 promise: "once it returns, it survives".

**C3. Four writer threads.** Makes queued writes common so the writer thread really groups several into one transaction, and the kill lands mid group commit. Rejected: one thread (only ever batches of one, so group commit is untested).

**C4. Each run writes ids from its own block (`(iteration + 1) * 10^9`).** A write that committed but was not acknowledged before the kill would otherwise collide with the next run's ids (primary-key error). Rejected: restarting from max acknowledged id + 1 (collides, see above); having the writer query `max(id)` on startup (more logic in the victim, and ids are text so ordering is awkward).

**C5. Any writer error is fatal (exit status 2), and the test checks the writer was still running just before the kill.** A writer that died on its own (busy, I/O error, PK clash) would otherwise look like a normal kill and hide a bug.

**C6. Default `StoreConfig` (`synchronous=FULL`).** Tests the configuration users get. Note that a process kill does not lose the OS page cache, so this test would also pass with `NORMAL`; it does not prove fsync works (see C9).

**C7. Randomness: seeded `SplitMix64`, seed from `CRASHTEST_SEED` or the wall clock, printed at start and on failure.** Run length per iteration is seeded, uniform 20-300 ms; short runs also kill the writer during process start, open and the first migration. The exact instruction the kill lands on depends on the OS scheduler and cannot be replayed; that is inherent to real-process crash testing and is stated in the test comments. Rejected: a fixed seed (explores the same timings every CI run).

**C8. `SystemTime::now` and `thread::sleep` allowed locally in the test** with `#[allow(clippy::disallowed_methods)]` and a comment. Test-only timing that does not touch the engine. `Instant::now` is not used at all.

**C9. Scope: process crashes only.** Power loss, torn writes and lost fsyncs need a fault-injecting file system (LazyFS, later in PLAN.md §9). Stated in the test's module doc.

**C10. Guard against a vacuous pass.** The test fails if no write at all was acknowledged across all runs, and reports how many runs were killed before their first acknowledgement.

**C11. Defaults: 15 iterations (≈3 s in CI), `CRASHTEST_ITERATIONS` for longer runs.** Keeps `cargo test --workspace` fast; soak runs are opt-in.
