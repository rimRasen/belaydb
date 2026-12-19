# Decisions: storage benchmarks (`crates/belaydb-bench`)

Made by the benchmark agent on 2026-12-19, for the lead to merge into
DECISIONS.md. Numbered B1.. to avoid clashing with D-numbers.

**B1. Separate crate `belaydb-bench`, benches only, plus a tiny fixture lib.**
The fixture (`BenchDb`: temp dir + store + parent workflow + `write_step`)
lives in `src/lib.rs` so it is unit-tested by `cargo test` (two tests check
it really inserts the rows the benches claim to measure). Rejected: benches
inside `belaydb-storage` (the lead owns that crate and is changing it; would
also add criterion to its dev-dependencies).

**B2. criterion 0.7, not the latest 0.8.2.** criterion 0.8 declares
`rust-version = 1.86`; the workspace MSRV is 1.85 and CI's MSRV job runs
`cargo clippy --workspace --all-targets` and `cargo test --workspace` on
1.85, which would compile the bench target and fail. Checked with
`cargo metadata` that no package in the lock file now declares a
rust-version above 1.85 (the MSRV build itself was not run locally: only the
stable toolchain is installed). Default features off (`cargo_bench_support`
only): no plots, no rayon, fewer dependencies for cargo-deny. Rejected:
raising the MSRV for a dev-only tool; excluding the crate from the workspace.
Revisit when the MSRV moves to 1.86+.

**B3. What a write is.** One `Store::write` inserting one new `steps` row
with a 1 KiB payload under one pre-created `workflows` row, using
`prepare_cached`. This is the engine's most frequent write (a step
checkpoint). Rejected: empty or tiny rows (would flatter the numbers);
updates (real checkpoints are inserts).

**B4. Payload is seeded pseudo-random bytes (splitmix64), not OS
randomness and not zeros.** Zeros could be compressed by a drive controller
and flatter results; a seed keeps runs writing identical data and keeps the
fixture free of real randomness (CLAUDE.md determinism rule, even though the
bench crate is outside `belaydb-core`). The same 1 KiB buffer is reused for
every row (an `Arc` clone per write), so payload generation is not measured.

**B5. Fresh database per configuration, not just per group.** Stronger than
asked: every sync mode × thread count × `max_batch` gets a new temp
database, so no configuration inherits a WAL or a larger file from the
previous one.
**B6. Concurrency is timed after a barrier.** Each criterion iteration is one
write on every thread (`Throughput::Elements(threads)`); threads are spawned
per sample, wait on a barrier, and the clock starts when the barrier
releases. Thread creation is not measured. Rejected: one iteration = one
write split across threads (with small iteration counts, 64 threads would
not all have work).

**B7. Flat sampling, 10 samples, 4 s, for throughput groups; 20 samples,
5 s for latency.** Iterations are milliseconds long under FULL; criterion's
default linear sampling and 100 samples would blow the 5-minute budget. The
whole suite benchmarks for about 70 s. Rejected: more samples (time budget);
fewer (wider confidence intervals than the already large run-to-run noise).

**B8. Latency percentiles from a separate fixed pass.** Criterion reports
per-sample means, not per-operation percentiles. After criterion's
measurement, 1000 individually timed writes on the same database give
p50/p90/p99/max, printed as `SUMMARY` lines. Rejected: recording latencies
inside criterion's routine (would mix in warm-up); adding an HDR histogram
dependency (sorting 1000 values is enough).

**B9. Batch size from `Store::stats()` deltas including warm-up.** No hook
exists to separate warm-up from measurement in criterion; the README says so.
Batch size is a property of the configuration, so including warm-up changes
it little.

**B10. `Instant::now` allowed locally in the bench file only**, on the two
timing functions, with a comment. `std::thread::sleep` and `SystemTime::now`
are not used.

**B11. Raw logs checked in** under `bench/results/2026-12-19-windows/`, so
every number in `bench/README.md` can be traced. Three back-to-back runs, all
reported, none discarded. Rejected: reporting only the best or one run (the
spread is the main finding).

**B12. No comparison with other engines yet.** PLAN.md §9 item 10 wants a fair
comparison with DBOS-on-SQLite; doing it fairly needs the same machine, the
same durability setting and an equivalent unit of work (a step checkpoint),
which needs the engine's step API first. Stated explicitly in the README.
