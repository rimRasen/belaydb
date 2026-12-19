# Roadmap

Summarised from `PLAN.md` §7 (scope by release) and §10 (milestones). The
plan uses exit criteria, not dates. Current state is tracked in
`PROGRESS.md`.

## Milestones

| # | Milestone | Exit criteria | State |
|---|---|---|---|
| M0 | Foundations | Workspace, CI on 3 OSes, lint/format, licence, guarantees spec draft | Done (CI on GitHub awaits a public repository) |
| M1 | Storage layer | Schema, migrations, pragmas, writer thread, group commit, property tests | Done |
| M2 | Core state machine | Start/claim/record/complete/cancel, leases, recovery, divergence detection; model tests | In progress |
| M3 | Simulator + fault VFS | Seeded simulation with crash injection; power-loss VFS; history checker; seeds run in CI | Planned |
| M4 | Timers + retries | Durable sleep, backoff with jitter, timeouts; covered by the simulator | Planned |
| M5 | Python SDK | Decorator API, asyncio support, wheels for 3 OSes, examples, docs | Planned |
| M6 | Operator tooling | CLI inspect/cancel/retry, structured logs | Planned |
| M7 | **v0.1 release** | Docs site, quickstart under 30 seconds, comparison page, correctness report draft, crates.io + PyPI | Planned |
| M8 | Messaging, queues, child workflows | G9 tested; queue limits | Planned |
| M9 | TypeScript SDK | napi-rs prebuilt binaries, npm | Planned |
| M10 | Observability + GC | OpenTelemetry, retention | Planned |
| M11 | v0.2 release + launch | Blog posts and launch announcements | Planned |
| M12 | Versioning, cron, Litestream, report v1 | v0.3 | Planned |

## What each release contains

**v0.1: the minimum worth publishing**

- Workflows and steps; retries with backoff and jitter; per-step timeouts.
- Durable sleep.
- Workflow IDs with idempotent start; get or await a result.
- Crash recovery with leases; several processes on one host.
- Cancellation and divergence detection.
- Python SDK.
- CLI: list, inspect history, cancel, retry failed.
- Guarantees spec, simulator and power-loss tests running in CI.

**v0.2**

- Messages and signals (send/receive), events.
- Queues with concurrency and rate limits.
- Child workflows.
- TypeScript SDK (Node).
- OpenTelemetry traces and metrics.
- Retention and garbage collection of finished workflows; database size
  management.

**v0.3**

- Workflow versioning (changing code safely while old runs are in flight).
- Scheduled (cron) workflows.
- Backups: a documented Litestream setup with an honest recovery point
  (asynchronous replication can lose the last seconds).
- Correctness report v1.
- Examples for popular agent frameworks.

**Later (v1.0 candidates)**

- Swift and Kotlin bindings (on-device agents).
- Synchronous replication or a LiteFS-style hand-off.
- Web inspector.

## Not planned before v1.0

Multi-machine clusters, a Postgres backend, a hosted service, a web dashboard
(a CLI comes first), and network file systems.

## Open decisions

- Project name.
- Async model (recommended: synchronous core on threads, async APIs in the
  SDKs), due in M2.
- Python API shape (recommended: `@workflow` / `@step` decorators), due in M5.
- Whether to write a small TLA+ model of the lease and recovery protocol
  (recommended, after M3).
- Guarantee details: the G6 lease rule under backward clock jumps, G8
  handling of long-overdue timers, and whether G5 lands in v0.1 or v0.2.
