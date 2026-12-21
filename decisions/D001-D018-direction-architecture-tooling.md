# Decisions: Direction, architecture, tooling

Index and rules: [`DECISIONS.md`](../DECISIONS.md).

## Direction (2026-12-19)

**D1. Project: embedded durable execution on SQLite (you).** Chosen from five researched candidates. Rejected: local-first permissions (research-heavy), offline ODK/DHIS2 sync (needs a partner organisation), multi-agent concurrency control (moving target), simulation-testing tools (crowded).

**D2. Angle: rigor-first (you).** Plain "durable execution on SQLite" turned out not to be a gap (DBOS Python/Go support SQLite; many small engines exist). We compete on published correctness evidence. Rejected: offline-first workflows (larger scope), contributing to DBOS (not our project).

**D3. Rust core with bindings (you). Python SDK first, TypeScript second.** Python is where agent code lives; TS has the largest app-developer audience.

**D4. Goals: open-source adoption and learning/portfolio (you).** Pace: near-daily sessions, so every task must fit one session and leave the repo green.

## Architecture (2026-12-19)

**D5. Step memoization, not event-sourced replay.** On resume the workflow function re-runs; finished steps return their saved result. Simpler and identical across languages. Rejected: Temporal-style replay (needs a determinism sandbox per language). Cost: users' workflows must call steps in the same order; mitigated by D6.

**D6. Divergence detection.** Each checkpoint stores the step's name; a mismatch on resume raises an error (guarantee G10) instead of returning the wrong result.

**D7. The Rust core never calls user code.** SDKs run user functions and report results. Keeps the cross-language layer small.

**D8. Payloads are opaque bytes plus an encoding tag.** The core never parses user data.

**D9. All time and randomness go through traits (`Clock`, `RandomSource`).** Required for deterministic simulation. Enforced by `clippy.toml` banning `SystemTime::now`, `Instant::now`, `thread::sleep` outside the sanctioned implementations. Verified the ban fires.

**D10. Two kinds of time.** Wall-clock (persisted, may jump) vs monotonic (in-process, never goes back). `ManualClock` can jump wall time backward to test clock corrections.

**D11. Own SplitMix64 instead of the `rand` crate.** 10 lines, fully seed-determined, one less dependency whose output could change between versions and break recorded seeds.

## Process and tooling (2026-12-19)

**D12. Placeholder crate names `engine-*`** (superseded by D64: renamed to `belaydb-*`). Naming is still open; consistent prefix makes the rename one search-and-replace.

**D13. Licence: dual MIT / Apache-2.0.** Rust ecosystem norm; Apache adds a patent grant.

**D14. Rust edition 2024, MSRV 1.85.** Checked all dependencies declare ≤ 1.85. CI tests MSRV on Linux.

**D15. CI: fmt, clippy with `-D warnings`, tests on Linux/macOS/Windows, cargo-deny.** Windows from day one because SQLite file locking differs there.

**D16. Line endings normalised to LF (`.gitattributes`).** Avoids CRLF churn between Windows and CI.

**D17. Commits stay local; nothing pushed.** There is no GitHub remote yet. Pushing (and making the code public) waits for you to create the repository.

**D18. Windows build quirks handled per shell, not in project config.** Your machine has a global `CC=gcc`, which made the bundled SQLite compile with gcc and fail to link. Tried a project `.cargo/config.toml` override; it broke because `cl.exe` is not on PATH outside a Developer shell. Decision: unset `CC` in the build shell and use a short `CARGO_TARGET_DIR` (long paths hit the 260-char limit). Documented in CLAUDE.md. Your global setting is untouched.
