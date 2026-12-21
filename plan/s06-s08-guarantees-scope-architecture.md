# Plan: Guarantees draft, scope by release, architecture

Index: [`PLAN.md`](../PLAN.md).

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
