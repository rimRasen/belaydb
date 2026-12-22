# Comparison with other engines

Facts about other projects were checked on **2026-12-21** against their own
docs and repositories, linked below. There are no performance numbers here.

**Read this first.** belaydb is new and unproven in production. It runs on one
machine only, has only a Python SDK, and has no cron yet. Messages, child
workflows and queues are built but not in the released 0.1.0 (see the
[Roadmap](roadmap.md)). If you need any of those today, pick another engine from
this page.

## At a glance

All of these save progress so that work continues after a crash. A *library*
runs inside your app; a *server* is a separate program that your app talks to.

| | What it is | Stores state in | Languages | Licence |
|---|---|---|---|---|
| **belaydb** | Library | One SQLite file | Python | MIT or Apache-2.0 |
| **Temporal** | [Server](https://docs.temporal.io/temporal-service) or cloud | [Cassandra, PostgreSQL, MySQL](https://docs.temporal.io/temporal-service/persistence) | [Eight SDKs](https://docs.temporal.io/encyclopedia/architecture/temporal-sdks) | [MIT](https://github.com/temporalio/temporal) |
| **DBOS Transact** | [Library](https://docs.dbos.dev/architecture) | Postgres; SQLite in some SDKs | [Python, TypeScript, Go, Java, Rust](https://www.dbos.dev/dbos-transact) | [MIT](https://github.com/dbos-inc/dbos-transact-py) |
| **Restate** | [Server, one binary](https://docs.restate.dev/installation), or cloud | [Its own replicated log, plus RocksDB](https://docs.restate.dev/references/architecture) | [TypeScript, Java/Kotlin, Python, Go, Rust](https://github.com/restatedev/restate), [Ruby](https://github.com/restatedev/sdk-ruby) | [BSL 1.1](https://github.com/restatedev/restate/blob/main/LICENSE) |
| **Hatchet** | Server or cloud | [PostgreSQL](https://docs.hatchet.run/v1/architecture-and-guarantees) | [Python, TypeScript, Go, Ruby](https://github.com/hatchet-dev/hatchet) | [MIT](https://github.com/hatchet-dev/hatchet) |
| **Inngest** | Server or cloud | [SQLite or Postgres, plus Redis](https://www.inngest.com/docs/self-hosting) | [TypeScript, Python, Go, Kotlin/Java](https://github.com/inngest/inngest) | [SSPL, later Apache-2.0](https://github.com/inngest/inngest/blob/main/LICENSE.md) |
| **Cloudflare Workflows** | Hosted service | [SQLite in Durable Objects](https://blog.cloudflare.com/building-workflows-durable-execution-on-workers/) | [TypeScript/JavaScript](https://developers.cloudflare.com/workflows/get-started/guide/), [Python](https://developers.cloudflare.com/workflows/python/) | Hosted |

**How they resume.** Some run your function again and reuse the saved results
of finished steps: belaydb, [DBOS](https://docs.dbos.dev/architecture),
[Inngest](https://www.inngest.com/docs/durable-execution/durable-workflows) and
[Cloudflare](https://blog.cloudflare.com/building-workflows-durable-execution-on-workers/).
[Temporal](https://docs.temporal.io/encyclopedia/event-history),
[Restate](https://docs.restate.dev/foundations/key-concepts) and
[Hatchet](https://docs.hatchet.run/v1/durable-tasks) replay a recorded log of
events. Either way, code between steps must make the same choices each time.

## The larger engines

**Temporal.** Choose it for many machines, many languages, or a hosted option. SQLite is
[for development and testing only](https://docs.temporal.io/temporal-service/persistence).
Its test guide describes
[injecting storage and network-call faults](https://github.com/temporalio/temporal/blob/main/docs/development/testing.md),
and a 2020 post describes
[taking server components down during long runs](https://temporal.io/blog/temporal-transparency-7).

**DBOS Transact.** The closest to belaydb in design. Choose it if you run
Postgres, or need queues, messages or several machines. What it says about
SQLite depends on the language:

- Python: the default, but
  [Postgres is recommended for production](https://docs.dbos.dev/python/reference/configuration).
- Go: [supported through an extra import](https://docs.dbos.dev/golang/reference/configuration).
- TypeScript: the [docs](https://docs.dbos.dev/typescript/reference/configuration)
  list only Postgres; a
  [pull request adding SQLite](https://github.com/dbos-inc/dbos-transact-ts/pull/1288)
  is open.
- Java: [PostgreSQL or CockroachDB only](https://docs.dbos.dev/java/reference/lifecycle).
- Rust: the [docs](https://docs.dbos.dev/rust/reference/configuration) list no
  SQLite option.

DBOS describes a [chaos test suite](https://www.dbos.dev/blog/how-to-test-durable-execution)
that crashes processes and cuts database connections. The
[chaos tests in its Python repository](https://github.com/dbos-inc/dbos-transact-py/tree/main/chaos-tests)
restart Postgres; they do not use SQLite.

**Restate.** Choose it for a replicated cluster without a separate database.
It keeps a public [Jepsen test suite](https://github.com/restatedev/jepsen) that
kills, pauses and disconnects nodes, and
[ran a short version while checking v1.8.2](https://github.com/restatedev/restate/issues/6207).
This is Restate's own testing, not a report by Jepsen. By default it
[fsyncs its log before acknowledging](https://docs.restate.dev/server/clusters).

**Hatchet.** Choose it for a task queue, scheduling and a dashboard on Postgres.
Its [embedded mode](https://docs.hatchet.run/v1/embedded) is for local testing.

**Inngest.** Choose it for event-driven functions, hosted or self-hosted. The
self-hosted server [uses SQLite by default](https://www.inngest.com/docs/self-hosting),
limited to one node. Its queue and run state sit in an in-memory Redis that is
saved to SQLite periodically, unless you connect your own Redis.

**Cloudflare Workflows.** Choose it if your app already runs on Cloudflare. The
SQLite storage it is built on
[copies each write to other machines](https://blog.cloudflare.com/sqlite-in-durable-objects/)
before confirming it, which a single local file cannot offer.

For Hatchet, Inngest and Cloudflare we searched docs, blogs and public
repositories and found no published report on crash, power-loss or
fault-injection testing. Inngest's code does include
[simulated crashes](https://github.com/inngest/inngest/blob/main/tests/execution/executor/wait_crash_test.go)
in its unit tests. All three may test more privately.

## Small engines that use SQLite

- **[OpenWorkflow](https://github.com/openworkflowdev/openworkflow)**
  (TypeScript, Apache-2.0): a library that reuses saved step results. It calls
  SQLite suitable for
  [single-server deployments and small-scale production](https://github.com/openworkflowdev/openworkflow/blob/main/apps/docs/docs/sqlite.mdx),
  and already has
  [signals, child workflows and cron](https://github.com/openworkflowdev/openworkflow/blob/main/apps/docs/docs/roadmap.mdx).
  Its [chaos test](https://github.com/openworkflowdev/openworkflow/blob/main/packages/openworkflow/worker/chaos.test.ts)
  stops and replaces workers at random, on Postgres.
- **[duroxide](https://github.com/microsoft/duroxide)** (Rust, with Python and
  Node SDKs; MIT; marked as a preview): a library that replays history. It has
  [restart tests on a SQLite file](https://github.com/microsoft/duroxide/blob/main/tests/recovery_tests.rs)
  and [formal TLA+ models](https://github.com/microsoft/duroxide/tree/main/docs/formal)
  of parts of its protocol.
- **[go-workflows](https://github.com/cschleiden/go-workflows)** (Go, MIT): a
  library in Temporal's style, with SQLite, MySQL, PostgreSQL and Redis storage.
- **[Obelisk](https://github.com/obeli-sk/obelisk)** (AGPL-3.0, pre-release): a
  single-binary server, not a library, that replays WebAssembly or JavaScript
  workflows. Its authors argue that
  [SQLite is enough for many cases](https://obeli.sk/blog/sqlite-is-all-you-need-for-durable-workflows/).

Choose one if it fits your language or has a feature belaydb lacks. We found no
power-loss tests in their repositories.

Two related projects:
[tool-journal](https://github.com/RaycarlLei/tool-journal) (TypeScript, MIT)
records single tool calls in SQLite, not workflows. It is tested by killing real
processes, but [not for power failure](https://github.com/RaycarlLei/tool-journal/blob/main/docs/contract.md).
Jepsen published an
[independent report on Orkes Conductor](https://jepsen.io/analyses/orkes-conductor-5.3.2),
a workflow server, in October 2026. It found lost workflows, since fixed. Neither
belaydb nor any engine in the table above is on
[Jepsen's list of reports](https://jepsen.io/analyses).

## What belaydb offers

- **A narrow target:** production use on one machine with a local disk, without
  a server or a separate database.
- **Written [guarantees](guarantees.md)**, with the assumptions they depend on.
  A step can run more than once if a crash comes before its result is saved.
- **Tests you can rerun.** The [correctness report](correctness.md) covers killed
  processes on Linux, macOS and Windows, and simulated power loss on Linux using
  LazyFS. It also lists what is not covered, such as disks that lie about fsync.

These are our own tests, not an independent review, and no substitute for years
of production use. As this page shows, others test crashes too.

Choose belaydb if you write Python, one machine is enough, and you want a
library and a file, not a service. Otherwise, choose one of the others.
