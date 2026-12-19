# Comparison with other engines

An honest comparison, based on the landscape research recorded in `PLAN.md`
§2 (2026-12-19). It covers architecture only: this project has no release
and no benchmarks yet, so there are no performance numbers here, and none
will be added without a published method.

**Read this first:** every other project below exists today. This
one is pre-alpha. If you need durable execution now, pick one of them.

## At a glance

| | What it is | Storage | Runs inside your app? | Choose it instead when |
|---|---|---|---|---|
| **This engine** (planned) | Library: one Rust core, Python then TypeScript SDKs | One SQLite file | Yes | You want single-machine production on SQLite, with published crash-testing evidence (once it exists) |
| **Temporal** | Server cluster, event-sourced replay | Server-side; SQLite only for local development | No | You need multiple machines and are willing to operate a cluster |
| **DBOS** | Library on Postgres | Postgres; SQLite supported in its Python and Go SDKs | Yes | You run Postgres, or need a working library today. DBOS recommends Postgres for production |
| **Restate** | Separate server/binary | Managed by that server (not covered by our research) | No | You are happy to run a separate service and want its model |
| **Hatchet** | Separate server/binary | Managed by that server (not covered by our research) | No | You are happy to run a separate service and want its model |
| **Cloudflare Agents / Workflows** | SQLite per Durable Object | SQLite, one per Durable Object | On Cloudflare | Your app already runs on Cloudflare |
| **Small embedded engines** (about ten on GitHub, in Go, Python, TypeScript, .NET and Rust) | SQLite-backed libraries | SQLite | Yes | You want something small that works today in your language |

## Where this engine differs

**Target: production on one machine.** Other SQLite options position SQLite
for development and testing (Temporal) or recommend Postgres for production
(DBOS). This engine treats a single machine with a local disk as the
production target, and states plainly what that excludes: multiple machines,
network file systems, disks that lie about fsync. See the
[guarantees](guarantees.md) and their assumptions.

**Evidence instead of claims.** The research found no evidence of crash
testing, power-loss testing or a written guarantee in the small SQLite
engines. This project's plan is a written guarantees spec, a deterministic
simulator, power-loss tests through a fault-injecting VFS, and a public
correctness report. None of that is finished yet; see the
[Roadmap](roadmap.md).

**One core for every language.** DBOS implements each language separately.
Here, every SDK sits on the same Rust core, so the same tested logic runs
under Python and TypeScript.

**Step memoization, like DBOS; not replay, like Temporal.** See
[Architecture](architecture.md) for the trade-off.

## Honest risks

- DBOS could declare SQLite production-ready. If it does, this project
  competes on published correctness evidence and on one core for all
  languages.
- Until v0.1 ships and the correctness report is published, the "rigour"
  claim is a plan, not a fact.

This page will be revised before v0.1 (milestone M7) with checked, cited
details for each project.
