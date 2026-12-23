# Introduction

> **Status: alpha.** The Rust engine and the Python SDK work and are heavily
> tested, but the project is young and unproven in production, and the API may
> change before 1.0. The [TypeScript package](typescript.md) is built but not
> released yet.

The project is called **belaydb**: a belay is the rope system that catches a climber who falls.

## What it is

A **durable execution engine** that runs *inside* your application, on a
single SQLite file. You write a workflow as an ordinary function made of
steps. The engine saves the result of each finished step to the database. If
the process crashes, the machine reboots or the power goes out, the workflow
resumes where it stopped and finished steps are not run again.

It is built as:

- a **Rust core** that owns all state in SQLite, and
- **language SDKs** (Python first, TypeScript second) that run your code and
  report results to the core.

The point of the project is rigour. Its promises are written down first, in
the [guarantees](guarantees.md), and each one is meant to be checked by tests
that inject real faults: crashes, simulated power loss, clock jumps. The
method, the results and the gaps are in the [correctness report](correctness.md).

If the vocabulary above is new to you, read [Concepts](concepts.md) first.

## Where things stand

| Milestone | State |
|---|---|
| M0 Foundations (workspace, CI, determinism traits, guarantees draft) | Done |
| M1 Storage layer (SQLite schema, writer thread, group commit) | Done |
| M2 Core state machine (workflows, steps, leases, recovery) | Done |
| M3 Simulator and power-loss tests | Done |
| M4 Durable sleep and retries | Done |
| M5 Python SDK | Done |
| M6 Operator command line, structured logs | Done |
| M7 v0.1 release | Done: 0.1.0 published on 2026-12-21 |
| M8 Messages, child workflows, queues | Done, in 0.2.0 |
| Transaction steps | Done, in 0.2.0 |
| M9 TypeScript SDK | Built, not on npm yet |
| M10 Deleting old runs, traces and metrics | Done, in 0.2.0 |
| M11 v0.2 release | Done: 0.2.0 published on 2026-12-23 |
| M12 Changing code, schedules, backups | Built, not released |

See the [Roadmap](roadmap.md) for what comes next.

## When NOT to use it

This engine is the wrong choice if:

- **You need more than one machine.** Multi-machine clusters, consensus and
  writers on several hosts are explicit non-goals until v1.0. Look at
  Temporal, Restate, Hatchet or DBOS on Postgres.
- **You already run Postgres and are happy to.** DBOS is a library built for
  Postgres and recommends it for production. See [Comparison](comparison.md).
- **Your database file would live on a network file system** (NFS, SMB). SQLite
  locking is unreliable there; the engine refuses known network locations.
- **Your disk or VM does not honour fsync.** The durability guarantees assume
  it does (assumption A1 in the guarantees).
- **You need exactly-once effects in external systems** (for example "send
  this email exactly once"). No engine can promise that on its own. This one
  gives you a stable idempotency key per step; the receiving system must use
  it to ignore duplicates. For your own tables in the same file it can:
  [transaction steps](transactions.md).
- **You want a hosted service or a web dashboard.** Neither is planned before
  v1.0. There is a [command line](cli.md) instead.
- **You need cron schedules today.** They are built, but come only with 0.3.
- **You need something proven in production.** It is well tested, but young.
