# Plan: Milestones, checklists, adoption, risks

Index: [`PLAN.md`](../PLAN.md).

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
