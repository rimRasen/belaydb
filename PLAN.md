# Project plan: rigor-first durable execution on SQLite

Status: draft 1, 2026-12-19. Working name: **"the engine"** (naming is an open decision, §13).

---

## 1. One-sentence pitch

A durable execution engine that runs *inside* your app on a single SQLite file, written in Rust with Python and TypeScript bindings, whose crash safety is **proven by published fault-injection and simulation testing**, not just claimed.

## 2. Why this, and why it can win

**The landscape (researched 2026-12-19):**

| Player | What it is | Weakness we exploit |
|---|---|---|
| Temporal | Server cluster, event-sourced replay | Heavy to operate; SQLite only for local dev |
| DBOS | Library on Postgres; SQLite in Python and Go | SQLite positioned for dev/test ("use Postgres for production"); each language is a separate implementation |
| Restate, Hatchet | Separate server/binary | Not embedded |
| Cloudflare Agents/Workflows | SQLite per Durable Object | Locked to Cloudflare |
| ~10 small GitHub engines (Go, Python, TS, .NET, Rust) | SQLite-backed, embedded | No evidence of crash testing, power-loss testing, or a written guarantee |

**Our wedge:** the first SQLite engine that treats *single-machine production* as the target and publishes evidence: a written guarantees spec, a deterministic simulator, power-loss tests, and a Jepsen-style correctness report. One Rust core means every language gets the same tested behaviour.

**Honest threat:** DBOS could declare SQLite production-ready. Our defence is the correctness evidence and a multi-language single core, both of which take them real work to match.

## 3. Goals and non-goals

**Goals**
1. Open-source adoption: other developers depend on it (target: real users filing issues within 3 months of v0.1).
2. Learning and portfolio: deep, demonstrable skill in storage durability, recovery protocols, and verification.

**Non-goals (say no to these until v1.0)**
- Multi-machine clusters, consensus, multiple writers across hosts.
- A Postgres backend (maybe after v1.0, never before).
- A hosted cloud service.
- A web dashboard (a CLI inspector is enough at first).
- Running on network file systems (NFS, SMB): SQLite locking is unreliable there; we detect and refuse.

## 4. Glossary (the terms this project lives on)

- **Durable execution:** the runtime records progress so a crashed program resumes where it stopped, without redoing finished work.
- **Workflow:** the long-running function the user writes. **Step:** one unit of work inside it (an API call, an LLM call) whose result gets checkpointed.
- **Checkpoint:** the saved record of a finished step (its output or error).
- **Recovery:** on restart, find unfinished workflows and resume them.
- **Idempotent:** running it twice has the same effect as once. Needed because a step can run, crash before its checkpoint is saved, and run again.
- **At-least-once / exactly-once:** how many times a step's effect happens. Honest truth: external side effects (sending an email) can only be at-least-once plus idempotency keys. True exactly-once is possible only when the effect lives in the same database transaction as the checkpoint.
- **Idempotency key:** a unique ID sent with an external call so the other side ignores duplicates.
- **Determinism (workflow code):** on resume, the workflow must call the same steps in the same order. If code changed or used randomness/time directly, the recorded history and the new run **diverge**; we must detect that, not silently corrupt.
- **WAL (write-ahead log):** SQLite's journal mode where changes go to a log first; allows readers during writes.
- **fsync:** the OS call that forces data onto disk. Until it returns, a power cut can lose the write. SQLite's `synchronous=FULL` fsyncs on every commit.
- **Lease:** a time-limited claim ("process 7 owns workflow X until 12:00:30") so a crashed process's work can be taken over safely.
- **Deterministic simulation testing (DST):** run the whole system with fake time, fake disk, and a seeded random scheduler, inject faults, and replay any failure exactly from its seed.
- **Linearizability / history checking:** record what operations happened and check them against the spec afterward.
- **FFI:** foreign function interface, how Python or TypeScript calls into Rust.
- **RPO (recovery point objective):** how much recent data you can lose in a disaster. Relevant to async replication.

## 5. Key design decisions (with recommendation)

### 5.1 Execution model — DECIDED: step memoization (DBOS-style), not event-sourced replay
- **Step memoization:** on resume, re-run the workflow function from the top; each step call looks up its checkpoint by (workflow_id, step_index) and returns the saved result instead of executing.
- **Event-sourced replay (Temporal):** record every event and rebuild state by replay; needs a determinism sandbox per language.
- **Why memoization:** far simpler, works the same in every language binding, no sandbox. Cost: workflow code must still be deterministic in step order, so we record each step's *name* with its index and raise a `DivergenceError` on mismatch.

### 5.2 Core/SDK split — DECIDED: Rust core owns state, SDKs own running user code
The core never calls user code. It exposes a small state-machine API; each SDK runs functions in its own language and reports results. This keeps FFI thin and avoids Rust running Python callbacks.

Core API sketch (all calls are transactional):
```
start_workflow(id, name, input, options) -> Started | AlreadyExists(status)
claim_runnable(worker_id, lease_ms, limit) -> [WorkflowHandle]
get_step(workflow_id, index) -> Some(checkpoint) | None
record_step(workflow_id, index, name, outcome)          // outcome = Ok(bytes) | Err(bytes)
sleep_until(workflow_id, index, wake_at)
send(dest_workflow_id, topic, payload, idempotency_key)
recv(workflow_id, index, topic, timeout)
complete_workflow(id, outcome) / cancel_workflow(id)
heartbeat(worker_id)  // extends leases
list / inspect / gc (operator APIs)
```

### 5.3 Concurrency model — DECIDED for v0.x
- One writer connection per process behind a dedicated writer thread; many reader connections.
- `journal_mode=WAL`, `synchronous=FULL` (default; `NORMAL` allowed only with a loud warning and documented loss window), `BEGIN IMMEDIATE` for writes, `busy_timeout` set.
- **Group commit:** batch several pending checkpoints into one transaction to get throughput without weakening durability. Each caller is released only after the batch's commit returns.
- Multiple processes on one host may share the file; coordination through leases in the database. Must be tested explicitly.

### 5.4 Payloads — DECIDED: core stores opaque bytes + an encoding tag
SDKs choose serialization (JSON by default, pickle/msgpack opt-in). Size limit per payload (default 2 MB) with a clear error; large blobs should be stored elsewhere and referenced.

### 5.5 Time — core never reads the clock directly
All time comes through a `Clock` trait. Production uses the system clock; the simulator uses a fake one. Same for randomness and IDs. This is what makes DST possible; it must be in from day one.

### 5.6 Async story — OPEN, recommendation below
The core is synchronous Rust (rusqlite) on its own threads; SDKs expose async APIs (Python asyncio, Node promises) that await results from those threads. Avoids forcing tokio on users and keeps FFI simple.

### 5.7 Details that bite later — DECIDED now
- **Bundle SQLite** (`rusqlite` `bundled` feature) so every platform runs the same tested SQLite version, not whatever the OS ships.
- **Leases use monotonic time within a process** and wall-clock only for persisted deadlines; document behaviour when the system clock jumps (NTP, sleep/resume of laptops).
- **WAL growth:** a long-running reader can stop WAL checkpoints and let the `-wal` file grow without limit; the engine runs periodic checkpoints and exposes WAL size as a metric.
- **Security:** checkpoints may hold secrets (API responses, user data). Create the database file with owner-only permissions, never log payloads by default, document encryption options (SQLCipher or OS disk encryption). No telemetry or phone-home, ever.
- **Process forking:** opening SQLite then `fork()`ing (common with Python multiprocessing/gunicorn) corrupts state; the Python SDK detects a changed PID and reopens connections.

## 6. Guarantees spec (written before code, published in docs)

The spec is the product. Draft list, each needs a precise wording and a test that checks it:

1. **G1 Durable start:** once `start_workflow` returns, the workflow survives any crash, including power loss (with `synchronous=FULL` on a disk that honours fsync).
2. **G2 Idempotent start:** starting the same workflow ID twice never creates two runs.
3. **G3 Checkpoint durability:** once `record_step` returns, that step never executes again for that workflow run.
4. **G4 At-least-once steps:** a step whose checkpoint was not recorded may run again after a crash. The step receives a stable idempotency key `(workflow_id, step_index)` for external calls.
5. **G5 Exactly-once transactional steps:** a step that only writes to the same SQLite database commits its writes and its checkpoint atomically.
6. **G6 Single owner:** at most one live worker executes a given workflow at a time, given leases and a clock skew bound (single host makes this easier; state the assumption).
7. **G7 Completion once:** a workflow reaches exactly one terminal state (completed, failed, cancelled).
8. **G8 Durable timers:** a sleep wakes at or after its deadline, never lost across restarts; wake latency bound documented.
9. **G9 Messages:** a sent message is delivered to `recv` at most once per receiving step and never lost after `send` returns; sends with the same idempotency key are deduplicated.
10. **G10 Divergence detection:** replaying a workflow whose step names/order changed raises an error and never returns the wrong checkpoint.
11. **G11 Explicit unsupported setups:** network file systems, disks that lie about fsync, and `synchronous=OFF` void G1/G3, and the engine warns or refuses.

## 7. Feature scope by release

**v0.1 (the minimum worth publishing)**
- Workflows, steps, retries with backoff and jitter, per-step timeouts.
- Durable sleep.
- Workflow IDs and idempotent start; get result / await result.
- Crash recovery with leases; multi-process on one host.
- Cancellation.
- Divergence detection.
- Python SDK.
- CLI: list, inspect history, cancel, retry failed.
- Guarantees spec + simulator + power-loss tests in CI.

**v0.2**
- Messages/signals (send/recv), events.
- Queues with concurrency and rate limits.
- Child workflows.
- TypeScript SDK (Node).
- OpenTelemetry traces and metrics.
- Retention and garbage collection of finished workflows; `VACUUM`/size management.

**v0.3**
- Workflow versioning (patching old runs safely while code changes).
- Scheduled/cron workflows.
- Backup story: documented Litestream setup, with honest RPO (async replication can lose the last seconds).
- Published correctness report v1.
- Adapters/examples for popular agent frameworks.

**Later (v1.0 candidates)**
- Swift/Kotlin bindings via UniFFI (on-device agents).
- Synchronous replication or LiteFS-style handoff.
- Web inspector.

## 8. Architecture

```
            Python app                    Node app
               |                              |
        python SDK (PyO3/maturin)     ts SDK (napi-rs)
               \                              /
                 ----------- Rust core -----------
                 | scheduler | recovery | timers |
                 | lease mgr | messaging | GC    |
                 |   storage layer (rusqlite)    |
                 |   Clock / Rng / Fs traits      |
                 ---------------------------------
                               |
                         one SQLite file (WAL)
```

**Repository layout (Cargo workspace + SDK folders)**
```
crates/core        engine logic, no I/O except through traits
crates/storage     SQLite schema, migrations, queries
crates/sim         deterministic simulator + fault-injecting VFS
crates/cli         operator CLI
sdk/python         PyO3 bindings + Pythonic API + tests
sdk/typescript     napi-rs bindings + TS API + tests
spec/              guarantees spec, optional TLA+ model
docs/              mdBook site
bench/             benchmarks with published methodology
examples/          AI agent, webhook processor, data pipeline
```

**Schema sketch (v0.1)**
- `workflows(id PK, name, status, input, output, error, attempt, lease_owner, lease_expires_at, created_at, updated_at, version)`
- `steps(workflow_id, idx, name, status, output, error, attempts, started_at, finished_at, PK(workflow_id, idx))`
- `timers(workflow_id, idx, wake_at)` with index on `wake_at`
- `messages(id PK, dest_workflow_id, topic, payload, idempotency_key UNIQUE, consumed_by_idx)` (v0.2)
- `schema_meta(version)` plus forward-only migrations, tested on upgrade from every released version.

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

## 10. Milestones

Pace: near-daily Claude Code sessions, hours limited by session limits. So every milestone is split into tasks that fit one session and leave the repo green (builds, tests pass). No calendar dates; exit criteria instead.

| # | Milestone | Exit criteria | What you learn |
|---|---|---|---|
| M0 | Foundations | Workspace, CI on 3 OSes, lint/format, license, CLAUDE.md, PROGRESS.md, guarantees spec draft v0 | Rust workspace, CI |
| M1 | Storage layer | Schema, migrations, pragmas, writer thread, group commit; property tests | SQLite internals, WAL, fsync |
| M2 | Core state machine | start/claim/record/complete/cancel, leases, recovery, divergence detection; in-memory model tests | Recovery protocols, leases |
| M3 | Simulator + fault VFS | Seeded DST running core with crash injection; power-loss VFS; history checker; CI runs seeds | DST, crash consistency |
| M4 | Timers + retries | Durable sleep, backoff with jitter, timeouts; covered by simulator | Time in distributed systems |
| M5 | Python SDK | Decorator API, asyncio support, wheels for 3 OSes, examples, docs | FFI, packaging |
| M6 | Operator tooling | CLI inspect/cancel/retry, structured logs | Operability |
| M7 | **v0.1 release** | Docs site, README quickstart under 30 seconds, comparison page, correctness report draft, crates.io + PyPI publish | Shipping |
| M8 | Messaging, queues, child workflows | G9 tested; queue limits | Messaging semantics |
| M9 | TypeScript SDK | napi-rs prebuilt binaries, npm publish | Cross-language API design |
| M10 | Observability + GC | OpenTelemetry, retention | Production readiness |
| M11 | v0.2 release + launch | Blog posts, Show HN, r/rust, agent-framework examples | Adoption |
| M12 | Versioning, cron, Litestream, report v1 | v0.3 | Schema/code evolution |

## 11. Project infrastructure checklist

- [ ] License: dual MIT / Apache-2.0 (Rust ecosystem norm).
- [ ] GitHub repo, branch protection, issue and PR templates, CONTRIBUTING, CODE_OF_CONDUCT, SECURITY.md.
- [ ] CI: fmt, clippy, tests, simulator seeds, Python and TS tests, 3 OSes; nightly long simulation run.
- [ ] Release automation: crates.io, PyPI wheels (maturin + cibuildwheel), npm prebuilt binaries (napi-rs).
- [ ] Semantic versioning, CHANGELOG, on-disk format version and upgrade tests.
- [ ] Docs: mdBook on GitHub Pages; guarantees spec page; "when not to use this" page.
- [ ] Minimum supported Rust/Python/Node versions declared.
- [ ] Dependency audit (`cargo audit`, `cargo deny`).
- [ ] Name check: crates.io, PyPI, npm, GitHub, and a basic trademark search.

## 12. Adoption plan

- **Audience first:** developers building AI agents and background jobs who want durability without running Postgres or Temporal (single-server apps, CLIs, desktop apps, edge boxes).
- **README:** a 10-line example that survives `kill -9`, plus a GIF of it.
- **Honest comparison page** vs DBOS, Temporal, Restate, and the small engines, including when to pick them instead.
- **Examples:** LLM agent with tool calls that survives crashes; webhook processor; local data pipeline.
- **Content:** one blog post per hard problem (fsync truth, testing SQLite power loss, group commit, divergence detection). These double as the portfolio.
- **Launch:** Show HN, r/rust, r/Python, Rust and Python newsletters, after v0.1 is solid. Not before.
- **Feedback loop:** talk to the first 10 users directly; keep a public roadmap.

## 13. Open decisions

| Decision | Recommendation | When |
|---|---|---|
| Project name | Short, available on all registries | Before M0 publish |
| Async model (§5.6) | Sync core + threads; async in SDKs | M2 |
| Python API shape | Decorators (`@workflow`, `@step`) like DBOS, for easy migration | M5 |
| TLA+ model | Yes, small, after M3 | M3–M4 |
| Allow `synchronous=NORMAL` | Allowed, off by default, warns | M1 |
| First SDK after Python | TypeScript | M9 |

## 14. Risks and mitigations

| Risk | Mitigation |
|---|---|
| DBOS makes SQLite production-grade | Compete on published evidence and one core for all languages; stay friendly, cite them |
| Scope creep | Non-goals list (§3); each release has a fixed scope |
| FFI and packaging pain (wheels, prebuilt binaries for 3 OSes) | Use maturin and napi-rs templates; set up release CI early (M0/M5) |
| Users write non-deterministic workflows | Divergence detection, clear docs, lint hints in SDKs |
| Disks/VMs that lie about fsync | Document; provide a `doctor` command that tests fsync behaviour |
| Windows locking and file differences | Windows in CI from M0 |
| Work spread over many short sessions loses context | CLAUDE.md (rules), PROGRESS.md (what is done, what is next), small green tasks |
| Burnout / stalling before v0.1 | v0.1 kept small; publish progress posts along the way |

## 15. How we work across Claude Code sessions

- `CLAUDE.md` in the repo: architecture rules (no clock calls outside `Clock`, no I/O in `core`), commands to build and test, coding standards.
- `PROGRESS.md`: current milestone, last finished task, next task, open questions. Updated at the end of every session.
- Each session: pick one task, write or extend tests first, implement, run the full test and simulator suite, update PROGRESS.md, commit.
- Every bug found by the simulator gets a regression seed checked into the repo.

## 16. "Did we miss anything?" checklist

- [x] Competitive check and honest positioning
- [x] Written guarantees before code
- [x] Testing strategy, including power loss
- [x] Cross-platform, packaging, releases
- [x] On-disk format versioning and upgrades
- [x] Security policy and dependency audits
- [x] Docs, examples, adoption
- [x] Operability (CLI, telemetry, retention, backups)
- [x] Workflow code changes over time (versioning, divergence)
- [x] Payload size limits
- [x] Unsupported environments stated
- [x] Session-by-session working method
- [x] Bundled SQLite version, clock jumps, WAL growth, secrets in payloads, fork safety (§5.7)
- [ ] Still to decide: name (§13)
