# Architecture

This page describes the intended design (from `PLAN.md` §5 and §8) and marks
which parts exist today. Terms are explained in [Concepts](concepts.md).

## The big picture

```text
            Python app                    Node app
               |                              |
        Python SDK (PyO3/maturin)     TypeScript SDK (napi-rs)
               \                              /
                 ----------- Rust core -----------
                 | scheduler | recovery | timers |
                 | lease mgr | messaging | GC    |
                 |   storage layer (rusqlite)    |
                 |   Clock / Rng / Fs traits     |
                 ---------------------------------
                               |
                         one SQLite file (WAL)
```

One Rust core holds all the durability logic. Each language gets a thin SDK
on top of it, so every language gets the same tested behaviour instead of a
separate re-implementation.

## Execution model: step memoization

On recovery, the workflow function runs again from the top. Each step call
looks up its checkpoint by (workflow ID, step index) and, if found, returns
the saved outcome instead of executing. Only steps without a checkpoint
actually run.

The alternative, event-sourced replay as in Temporal, records every event
and rebuilds state by replaying it; it needs a determinism sandbox in every
language. Memoization was chosen because it is simpler and works the same in
every binding. Its cost is that workflow code must call steps in a
deterministic order. Each checkpoint therefore stores the step's *name*, and
a name mismatch on resume raises a divergence error (guarantee G10).

## Core/SDK split: the core never calls user code

The Rust core owns state; SDKs own running user code. The core exposes a
small, transactional state-machine API, and each SDK runs functions in its
own language and reports results back. This keeps the foreign-function
interface (FFI) thin and avoids Rust having to call Python or JavaScript
callbacks.

Planned core API (a sketch; it will change during M2):

```text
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

A typical run, from the SDK's point of view: claim a runnable workflow,
call the user's function, and for every step call ask the core for a
checkpoint (`get_step`); if there is none, run the step and `record_step` the
outcome; finally `complete_workflow`.

## Payloads are opaque

Inputs, outputs and step results are stored as **opaque bytes plus an
encoding tag** (for example `json`). The core never parses them; the SDK
chooses the serialization (JSON by default, others opt-in). The plan sets a
per-payload size limit (default 2 MB) with a clear error; large data should
be stored elsewhere and referenced.

## Concurrency model

- One writer connection per process, owned by a dedicated writer thread, plus
  a pool of read-only connections.
- WAL journal mode, `synchronous=FULL` by default, write transactions started
  with `BEGIN IMMEDIATE`, and a busy timeout.
- **Group commit**: pending writes are batched into one transaction; each
  caller is answered only after that transaction commits.
- Several processes on one host may share the file; they coordinate through
  leases stored in the database.

This part exists today; see [Storage design](storage.md).

## Async story (open decision)

The recommendation is a synchronous Rust core on its own threads, with SDKs
exposing async APIs (Python `asyncio`, Node promises) that wait on those
threads. That avoids forcing the tokio runtime on users and keeps the FFI
simple. It is to be settled during M2.

## Determinism traits

Deterministic simulation testing only works if nothing in the engine reads
real time or real randomness behind the simulator's back. So all of it goes
through two traits in `engine-core`:

- **`Clock`** with two methods: `now_unix_ms()` for wall-clock time (persisted;
  may jump) and `monotonic()` for in-process durations (never goes backward).
  Implementations: `SystemClock` (the one place real time is read) and
  `ManualClock` (tests and the simulator move it by hand, including jumping
  wall time backward to test clock corrections).
- **`RandomSource`** with `next_u64()` and an unbiased `next_below(bound)`.
  Implementation: `SplitMix64`, a ten-line generator fully determined by its
  seed. It is written in-house rather than taken from the `rand` crate so a
  dependency upgrade can never change the numbers behind a recorded seed.

The rule is enforced mechanically: `clippy.toml` bans
`std::time::SystemTime::now`, `std::time::Instant::now` and
`std::thread::sleep` everywhere except the sanctioned implementations, which
opt out explicitly with `#[allow(clippy::disallowed_methods)]` and a comment.

The simulator crate's `SimEnv` builds a `ManualClock` (starting at a fixed
date) and a `SplitMix64` from one seed, so one number reproduces a whole run.

## Other rules the code follows

- `engine-core` does no I/O; it reaches the outside world only through traits.
- No `unsafe` code (`unsafe_code = "forbid"` for the whole workspace). The
  only planned exception is the fault-injecting VFS, which will need a written
  justification.
- No telemetry, no network calls, no logging of payloads.
- SQLite is bundled (compiled into the engine) so every platform runs the
  same tested SQLite version, not whatever the operating system ships.

## Crate layout

Crate names use the placeholder prefix `engine-` until the project is named.

| Path | Purpose | State |
|---|---|---|
| `crates/engine-core` | Engine logic, no I/O except through traits. Today: `Clock`, `RandomSource` | Traits done; state machine in M2 |
| `crates/engine-storage` | SQLite schema, migrations, writer thread, readers | Done (M1) |
| `crates/engine-sim` | Deterministic simulator and fault-injecting VFS. Today: `SimEnv` | Scaffold; filled in M3 |
| `crates/engine-cli` | Operator CLI (list, inspect, cancel, retry) | Placeholder; M6 |
| `sdk/python` | PyO3 bindings and Pythonic API | Placeholder; M5 |
| `sdk/typescript` | napi-rs bindings and TypeScript API | Placeholder; M9 |
| `spec/` | Guarantees spec (optionally a TLA+ model later) | Draft v0 |
| `docs/` | This book | — |

Planned later: `bench/` (benchmarks with published method) and `examples/`
(AI agent, webhook processor, data pipeline).
