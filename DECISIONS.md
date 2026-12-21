# Decisions log

Every decision made on the project, newest section last. Each entry: what, why, what was rejected. "You" = decided by the project owner; everything else was decided by Claude under the standing instruction to keep working without asking. Any of these can be reversed; say which.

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

## Storage layer, M1 (2026-12-19)

**D19. One writer thread with group commit.** All writes go to one thread that runs every already-queued operation in one transaction and commits once; callers are answered only after the commit. One fsync serves many writes. Rejected: a mutex around one connection (no batching), multiple writer connections (SQLite serialises them anyway, with lock contention).

**D20. Batching never waits.** The writer takes only what is already queued; it never sleeps to collect more. No added latency when idle, and no clock needed.

**D21. Each operation runs in its own SAVEPOINT.** A failing or panicking operation rolls back only its own changes; the rest of the batch commits. Tested, including a property test over random mixes of success, failure and panic.

**D22. An operation that ends the transaction itself (COMMIT/ROLLBACK) poisons the batch.** The whole batch rolls back and every caller gets an error; the writer keeps running. Detected via `is_autocommit()`.

**D23. Bounded write queue (4096).** Back-pressure instead of unbounded memory growth.

**D24. `synchronous=FULL` default; `NORMAL` allowed with a warning.** Warnings are returned by `Store::warnings()` rather than logged, because the engine has no logging dependency and the SDK decides how to show them (G11: never silent).

**D25. `fullfsync=ON` and `checkpoint_fullfsync=ON`.** On macOS a plain fsync only reaches the drive cache. No effect on other systems.

**D26. Database file created owner-only (0600 on Unix).** Checkpoints may contain secrets. SQLite gives the WAL files the same permissions.

**D27. Refuse network file systems, best effort.** Windows: UNC paths. Linux: statfs magic numbers (NFS, SMB/CIFS, AFS, Ceph, 9p, Lustre, GPFS). macOS/BSD: statfs type name. FUSE is allowed on purpose (our power-loss tests will use LazyFS, which is FUSE). Known gap: mapped network drive letters on Windows are not detected.

**D28. File ownership and schema versioning.** `PRAGMA application_id = 0x44455831` ("DEX1") marks our files; foreign or unmarked non-empty databases are refused. `PRAGMA user_version` is the schema version; migrations are forward-only, each in the same transaction as its version bump, and a file from a newer engine is refused.

**D29. Schema v1 stores fewer states.** Workflow status is only pending / completed / failed / cancelled. "Running" = pending with a valid lease; "sleeping" = has a timer row. A step row exists only once the step finished: the row is the checkpoint (G3). STRICT tables, CHECK constraints, foreign keys with cascade.

**D30. Reads run in a snapshot transaction on pooled `query_only` connections.** Consistent multi-query reads; a connection whose closure panicked is discarded, never reused.

**D31. Dependencies: `rusqlite` (bundled SQLite), `thiserror`, `nix` (Unix statfs only).** Bundling means every platform runs the same tested SQLite version.

## Team (2026-12-19)

**D32. Multi-agent build (you asked).** The critical path (M2 core state machine, which everything depends on) stays with the lead (Claude, this session). Independent work goes to parallel agents, each in its own git worktree and branch, touching disjoint files. The lead reviews and merges each branch only after tests pass.

## Core state machine, M2 (2026-12-19)

**D33. `belaydb-core` talks to `belaydb-storage` directly; no storage trait.** The simulator must test real SQLite (via a fault-injecting file layer later), so an abstract storage interface would only hide what we need to test. Time and randomness stay behind traits. Rejected: an in-memory storage implementation for tests (would test the fake, not SQLite).

**D34. `Store::write_with` added: write closures may fail with the caller's error type.** Any `Err` rolls back that operation, so engine-level errors (LeaseLost, Divergence) never leave partial writes. `write` keeps its signature, so other crates were unaffected.

**D35. Recovery = lease expiry.** No separate recovery routine: a crashed worker stops renewing, its lease expires, and `claim` picks the run up again. One code path for "first run" and "resume after crash", so it gets all the testing.

**D36. Fencing by attempt number (G6).** Every claim increments `attempt`; every write under a lease checks owner, attempt, pending status and expiry inside the same transaction. Consequence found while testing: G6 holds whatever the clocks do. Clock jumps can only cause an extra re-execution (already allowed by G4). Spec A4 and G6 rewritten accordingly (guarantees draft v1).

**D37. "Now" is read inside the write transaction,** not when the request is queued, so lease checks use the time the change commits.

**D38. Worker IDs are random per process.** A restarted worker is a new worker; its predecessor's leases just expire. Rejected: stable worker IDs that reclaim their own leases on restart (faster recovery, but a second process started with the same ID would be indistinguishable from the first).

**D39. Claim order: oldest first (created time, then ID).** Fair and deterministic, which the model test relies on.

**D40. Cancel needs no lease and is idempotent.** Cancelling a cancelled run succeeds; cancelling a completed or failed run fails (G7). The running worker learns on its next write (LeaseLost).

**D41. Idempotency key format `len:id:index`.** Length-prefixed so no workflow ID can make two different (ID, step) pairs produce the same key (a plain `id:index` can collide).

**D42. IDs, names and encodings: 1-255 bytes, no control characters.**

**D43. Model-based testing.** A ~100-line in-memory reference model of the guarantees runs random sequences of start/claim/advance-time/record/lookup/complete/cancel/renew/release against both the model and the real engine, comparing every result and the stored state after every operation (64 cases of up to 80 operations per run).

**D44. Not in M2, by design:** step parallelism rules (whether step N+1 may be recorded before N), retries/backoff and timers API (M4), messages (M8). The schema already has the timers table and `claim` already skips sleeping runs.

## Made by the parallel agents (2026-12-19), reviewed and merged by the lead

Full entries, with reasons and rejected options, are in `decisions/`: `crashtest.md` (C1-C11), `docs.md` (DOC1-DOC12), `python-sdk.md` (PY1-PY10), `bench.md`. The ones that matter most:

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

## Name and repository (2026-12-19)

**D64. Project name: belaydb.** Checked 27 candidates against crates.io, PyPI and npm; 11 were free on all three. Chose `belaydb`: free on all registries including every sub-crate name (`belaydb-core`, `-storage`, `-sim`, `-cli`), no GitHub repository with that name, and a web search found no software using it. Meaning: a belay is the rope system that catches a climber who falls, which is what the engine does for a crashed workflow. Rejected: `duralite` (descriptive, but 4 GitHub repos already use it), `steplite` (5 repos), and taken names such as `cairn`, `ratchet`, `keel`, `belay`. Not done: a formal trademark search. Crates, folders, the Python package and docs were renamed; crate names inside older entries of this log were updated to match the code.

**D65. Code of Conduct contact: hany.sohi@gmail.com** (given by you for this purpose).

**D66. GitHub repository created private.** Publishing the code is easy to do later and hard to undo; a private repo still runs CI. Make it public when you are ready (Settings → General → Change visibility, or `gh repo edit --visibility public --accept-visibility-change-consequences`).

## First CI run (2026-12-19)

The first CI run on GitHub passed on Linux, macOS and Windows (fmt, clippy, all tests, wheels, docs) and failed three jobs. Fixes:

**D67. Security fix: upgrade to `rusqlite` 0.44 (bundled SQLite 3.55.0); minimum Rust raised from 1.85 to 1.89.** `cargo deny` reported RUSTSEC-2026-0459 / CVE-2026-119375: SQLite before 3.54.0 can return uninitialized memory when it opens a database together with a `-wal` file of a different page size. Exposure is local (an attacker must plant crafted files that the engine then opens), but a rigor-first engine should not ship a known CVE, and we have no users who depend on the old minimum Rust. The patched crates need Rust 1.88-1.89. Rejected: suppressing the advisory in `deny.toml` (would hide exactly what that job exists to catch); pinning a system SQLite (loses the "same tested SQLite everywhere" property, D31). The benchmark results in `bench/` were measured before the upgrade and say so.

**D68. Python floor raised from 3.9 to 3.11 (`abi3-py311`).** 3.9 and 3.10 are end-of-life, and GitHub's Ubuntu 26.04 runner no longer offers 3.9. The oldest-Python test job runs on `ubuntu-24.04` so it does not break again when the default image drops another version.

**D69. Model test uses the `entry` API.** Clippy in Rust 1.89 flags `contains_key` followed by `insert`; newer clippy did not. CI's minimum-version job exists to catch exactly this.

**D70. Repository made public (you, 2026-12-19).** Supersedes the private default in D66. Checked first: no uncommitted work, no credentials in any commit, and the only email in files and commit authors is the contact address you chose.

**D71. Build cache removed after every Claude Code turn (you asked: it was filling the C: drive).** A Stop hook in the machine-local `.claude/settings.local.json` runs `.claude/clean-build-cache.ps1`, which deletes regenerable build output: the repo's `target/`, `CARGO_TARGET_DIR`, Claude scratchpad build folders, and `%TEMP%\eng-*` agent folders (git worktrees only if fully merged and clean). It keeps `~/.cargo/registry` (downloaded sources). Both files are gitignored because the paths are specific to this machine. Cost: the first build of every turn is a full rebuild (about 1-2 minutes here). Rejected for now: moving builds to another drive with more space (F: has ~277 GB free), which would keep incremental builds fast; easy to switch to if rebuild time becomes annoying.

**D72. Build-cache cleanup made global, for every Rust project (you asked).** Replaces D71's project-only hook, so it no longer depends on any session remembering to set it up. A Stop hook in your `~/.claude/settings.json` runs `~/.claude/scripts/clean-rust-build-cache.ps1` after every turn in every project. It finds cargo build folders by cargo's own marker file (`.rustc_info.json`) in the current project, `CARGO_TARGET_DIR` and `%TEMP%`, so it never deletes source code, and it skips a build folder that a cargo build is using at that moment (cargo locks `.cargo-lock` while building), so a build in another session is not broken. Tested: deleted a finished build folder, kept a locked one, deleted that one once released; a run takes about 1 second. Still kept: `~/.cargo/registry`.

## Power-loss testing, M3 part 2 (2026-12-19)

**D73. Power loss is simulated with LazyFS, in CI on Linux.** Chosen over a fault-injecting SQLite file layer for now because it needs no `unsafe` code and tests the real path through SQLite and the OS file API. Pinned to LazyFS 0.3.1 (commit 045a0b3, MIT) so the fault model can't change under us. Runs in its own `power-loss` workflow on `ubuntu-24.04` on every push. Not run locally: WSL here would need `sudo apt install` (a password), and CI gives a public record anyway.

**D74. Every power-loss result is paired with a negative control.** The same loop with `synchronous=NORMAL` must lose acknowledged writes, and the workflow fails if it doesn't. It runs before the real test. Without it, a passing test could just mean the harness can't see loss. First run: NORMAL lost writes in 29 of 30 power cuts; FULL kept all 93,169 acknowledged writes across 100 cuts.

**D75. One power cut = kill the writer, then `lazyfs::clear-cache`, then wait for LazyFS's `finished::clear-cache` reply** before reopening. Killing first means nothing writes between the cut and the check; waiting for the reply means verification never races the cache drop. The test verifies after every cut (not only at the end) so a loss is pinned to its iteration.

**D76. Tests needing LazyFS are `#[ignore]`d and run with `--ignored` by the workflow,** rather than skipping silently when LazyFS is missing, so a normal `cargo test` never reports a power-loss test as passed when it did not run.

**D77. Correctness report started** (`docs/src/correctness.md`): what was tested, numbers with the CI run they came from, the negative control, and an explicit "not covered" list (lying disks, directory-entry durability, torn writes, crash during open under power loss, macOS/Windows, the engine layer).

**D78. Two CI setup fixes worth remembering:** GitHub rejects `runner.temp` in job-level `env` (set paths in a step via `$GITHUB_ENV`); LazyFS's mount script always passes FUSE `allow_other`, which needs `user_allow_other` in `/etc/fuse.conf` for a non-root user.

## Timers and retries, M4 (2026-12-19)

**D79. A sleep and a retry delay are both a "suspension": a timer row plus giving the lease back.** `claim` already skipped runs with a future timer (D44); now it also deletes the timers of the runs it hands out. Waking up = becoming claimable, so G8 needs no separate timer machinery and holds whatever happens to the worker that set the deadline. Rejected: the worker keeping its lease and waiting in memory (lost on crash; holds a lease for hours); a separate wake-up scheduler (a second code path that could fire early).

**D80. A sleep is recorded as the step's checkpoint immediately,** with the deadline as its payload (encoding `belaydb.sleep`). The run can't be claimed before the deadline, so by the time a replay reaches the sleep it is over and the call returns `Elapsed`. Zero-length sleeps record the step and don't suspend. Rejected: recording the checkpoint only after waking (needs a wake-up write and a clock comparison in the SDK).

**D81. Retry budgets are durable (`step_failures`, schema v2).** A crash must not reset the count, or a crash loop could retry a step forever. Rows exist only between the first failure and the final outcome. When the budget is spent, the error becomes the step's recorded outcome (`Outcome::Err`) and the workflow continues with it; workflow code decides what a failed step means. Successful steps record how many executions they took (`steps.attempts`).

**D82. Backoff is exponential with "equal jitter":** delay in [full/2, full] where full = min(max_backoff, initial × 2^(failures−1)). Half fixed so a retry is never immediate; half random so many failing runs spread out. Rejected: "full jitter" [0, full] (can retry immediately), no jitter (thundering herd). Jitter comes from the engine's `RandomSource` (`Engine::with_rng`), so simulator seeds fix every delay.

**D83. Long-overdue deadlines (open question from the spec) fire as soon as a worker claims them, with no special rate limit.** `claim`'s `limit` already bounds how many runs a worker takes at once, and claim order stays oldest-created first. Revisit if a real outage shows a burst problem.

**D84. Per-step timeouts are the SDK's job, not the core's.** The core never runs user code (D7), so it can't interrupt it. The SDK enforces a timeout (async cancellation) and reports it through `fail_step` like any other failure, so it counts against the retry budget. Long steps must renew their lease. This moves the "per-step timeouts" item of M4 into M5.

**D85. G8 reworded** to what the engine can promise: never handed out before the deadline (wall clock at claim time), never lost; wake latency after the deadline depends on how often workers poll, which `next_wake_at` makes efficient and the SDK will document.

**D86. M4 testing split across two agents (you allowed sub-agents).** The core API (schema v2, `sleep`, `fail_step`, `next_wake_at`) was built and committed first by the lead, because both test extensions depend on it. Then two agents worked in parallel in separate worktrees on disjoint files: the seeded simulator (`decisions/sim-m4.md`, S1-S10) and the model-based test (`decisions/model-m4.md`, MM1-MM9). Both found no engine bugs. Because "no failures" could mean "checks not wired in", each agent also planted deliberate bugs in its own checker (3 in the simulator, 6 in the model), and every one was caught. The lead re-ran 1,000 seeds the agent had not used (5001-6000): no violations.

**D87. Simulator now checks `next_wake_at()` for exact equality** with the earliest pending deadline (stricter than "never later"), and fences "zombie writes": writes with a lease the worker gave back on sleep, retry or completion must fail. Leases lost to expiry are excluded from that check on purpose: after a backward clock jump an expired, un-reclaimed lease can become valid again, which G6 allows.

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

**D98. Choices the SDK author made beyond the spec, accepted:** step positions are taken at call time (so `asyncio.gather` is deterministic); once a run is interrupted every later engine call from it raises again, so even a bare `except:` can't resurrect it; engine errors never surface as ordinary exceptions in workflow code; `stop` is graceful at step boundaries; a non-JSON workflow result fails the run with `TypeError`; sleeps and backoffs round up to whole milliseconds. Full list: `decisions/python-sdk-m5.md` (PS1-PS16).

**D99. Native-layer gaps to close (from the SDK author):** N1 `lookup_step`/`history` don't return a step's attempt count (the SDK stores it in the failure payload as a workaround); N2 no explicit `Engine.close()`; N3 no name filter on `claim`. None blocks v0.1; all three are small Rust changes.

## Review fixes (2026-12-21)

**D100. The Python worker tracks executions, not run IDs.** A review found that a worker can claim a run again while its old execution is still inside a step (the lease expired, for example when a laptop resumed). Both executions shared one entry in the worker's table, so when the old one ended, the new one's lease was no longer renewed, and a step longer than the lease restarted forever. Each execution now has its own entry: renewed, counted against `concurrency`, and waited for on shutdown. The old execution still can't write (G6), and the step may run twice (G4 allows it). Rejected: giving the new lease to the old execution, which avoids the second run but needs careful locking between the renewal thread and workflow code; refusing the claim, which would claim and release in a loop until the old execution ends.

**D101. A step's position is (branch, index), not one number per run. Corrects D98.** D98 said `asyncio.gather` was deterministic. That was true only when each branch had one step. With two or more, positions depended on which branch was faster, so a replay could silently return one branch's result to another. Each parallel branch now numbers its own steps, and gets its own number when its task is created, which workflow code does in a fixed order. The worker does this with a task factory on its own event loop, so `gather`, `TaskGroup` and `create_task` need no special API. Database schema v3 adds a `branch` column to `steps`, `timers` and `step_failures`; older databases are upgraded, with existing steps on the main line. Positions, idempotency keys and history of workflows without parallel branches are unchanged. The engine only stores the branch path, so the TypeScript SDK can follow the same rule. Done now because it changes the database format and nothing is published yet. Rejected: packing branch and index into one integer (limits nesting, unreadable in the database); numbering a branch at its first step (depends on timing again); a special `belaydb.gather` (plain `asyncio.gather` would stay a silent trap); forbidding parallel branches (a core use case for agents).

**D102. Known limits of D101.** (a) Completion order still must not steer a workflow (`as_completed`, `FIRST_COMPLETED`, queues between branches); if two calls of the same step swap places, G10 can't see it. Storing a fingerprint of each step's arguments would catch most such cases and is worth considering before v0.1. (b) Python 3.11's `asyncio.wait_for` creates a task and later versions don't, so a run in flight that wraps a workflow coroutine in `wait_for` can change its branch numbers when Python is upgraded from 3.11. (c) A run in flight from schema v2 with multi-step parallel branches will run those steps again. Nobody has released data in that state.
