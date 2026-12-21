# Plan: Key design decisions

Index: [`PLAN.md`](../PLAN.md).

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
