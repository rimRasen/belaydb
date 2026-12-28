# Roadmap

Summarised from `PLAN.md` §7 (scope by release) and §10 (milestones). The
plan uses exit criteria, not dates. Current state is tracked in
`PROGRESS.md`.

## Milestones

| # | Milestone | Exit criteria | State |
|---|---|---|---|
| M0 | Foundations | Workspace, CI on 3 OSes, lint/format, licence, guarantees spec draft | Done |
| M1 | Storage layer | Schema, migrations, pragmas, writer thread, group commit, property tests | Done |
| M2 | Core state machine | Start/claim/record/complete/cancel, leases, recovery, divergence detection; model tests | Done |
| M3 | Simulator + fault VFS | Seeded simulation with crash injection; power-loss VFS; history checker; seeds run in CI | Done, with LazyFS instead of a VFS |
| M4 | Timers + retries | Durable sleep, backoff with jitter, timeouts; covered by the simulator | Done |
| M5 | Python SDK | Decorator API, asyncio support, wheels for 3 OSes, examples, docs | Done |
| M6 | Operator tooling | CLI inspect/cancel/retry, structured logs | Done |
| M7 | **v0.1 release** | Docs site, quickstart under 30 seconds, comparison page, correctness report draft, crates.io + PyPI | Done: 0.1.0 published on 2026-12-21 |
| M8 | [Messaging, queues, child workflows](messaging.md) | G9 tested; queue limits | Done, in 0.2.0 |
| – | [Transactional steps](transactions.md) (G5) | G5 tested under crashes and power loss | Done, in 0.2.0 |
| M9 | [TypeScript SDK](typescript.md) | napi-rs prebuilt binaries, npm | Built, not on npm yet |
| M10 | Observability + GC | [OpenTelemetry](telemetry.md), [retention](retention.md) | Done, in 0.2.0 |
| M11 | v0.2 release + launch | Blog posts and launch announcements | 0.2.0 published on 2026-12-23; announcements planned |
| M12 | [Versioning](changing-code.md), [long-running workflows](long-running.md), [cron](schedules.md), [backups](backup.md), [report v1](correctness.md) | v0.3 | Done, in 0.3.0 |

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

- Transactional steps: your own database writes and the checkpoint in one
  transaction (G5).
- Messages and signals (send/receive), events.
- Queues with concurrency and rate limits.
- Child workflows.
- TypeScript SDK (Node).
- OpenTelemetry traces and metrics.
- Retention and garbage collection of finished workflows; database size
  management.

**v0.3**

- Workflow versioning (changing code safely while old runs are in flight).
  Done, in 0.3.0.
- Scheduled (cron) workflows. Done, in 0.3.0.
- Backups (guide written): a documented Litestream setup with an honest recovery point
  (asynchronous replication can lose the last seconds).
- Correctness report v1 (written): a table with the evidence and the gaps of each guarantee
- Examples for popular agent frameworks.

**After v0.3**

- Steps that [say "not yet"](python.md#waiting-for-something-outside). Built, not
  released.

**Later (v1.0 candidates)**

- Swift and Kotlin bindings (on-device agents).
- Synchronous replication or a LiteFS-style hand-off.
- Web inspector.

## Not planned before v1.0

Multi-machine clusters, a Postgres backend, a hosted service, a web dashboard
(a CLI comes first), and network file systems.

## Open decisions

- Whether to write a small TLA+ model of the lease and recovery protocol
  (recommended).
