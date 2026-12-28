# Architecture

This page describes the design (from `PLAN.md` §5 and §8). Parts that don't
exist yet are marked. Terms are explained in [Concepts](concepts.md).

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
and rebuilds state by replaying it. That puts stricter rules on workflow code,
which each SDK has to teach or enforce (Temporal's Python SDK runs workflows in
a sandbox for this). Memoization was chosen because it is simpler and works the
same in every binding. Its cost is that workflow code must call steps in a
deterministic order. Each checkpoint therefore stores the step's *name*, and
a name mismatch on resume raises a divergence error (guarantee G10).

## Core/SDK split: the core never calls user code

The Rust core owns state; SDKs own running user code. The core exposes a
small, transactional state-machine API, and each SDK runs functions in its
own language and reports results back. This keeps the foreign-function
interface (FFI) thin and avoids Rust having to call Python or JavaScript
callbacks.

The core API as built in M2 (`belaydb_core::Engine`; every call is one
transaction):

```text
start_workflow(id, name, input)       -> Started | AlreadyExists { name, status, same_input }   (G1, G2)
claim(worker, limit)                  -> [Lease]   oldest runnable first; attempt += 1
renew(lease) / release(lease)         extend or give back a lease                    (G6)
lookup_step(lease, index, name)       -> None | Some(outcome) | Divergence           (G10)
sleep(lease, index, name, duration)   -> Elapsed | Sleeping { wake_at }              (G8)
fail_step(lease, index, name, err, policy) -> RetryScheduled { wake_at } | GaveUp
postpone_step(lease, step, delay, limit) -> Postponed { until } | TimedOut             (G18)
postponed_until(lease, step)          -> None | Some(until), asked before each execution (G18)
next_wake_at()                        earliest pending deadline, for idle workers
record_step(lease, index, name, outcome)                                             (G3, G6)
begin_step(lease, step)               -> transaction: execute(sql), commit(result)  (G5, G6)
complete(lease, outcome)              final Ok or Err outcome                        (G7)
cancel(workflow_id)                   no lease needed; idempotent
retry_failed(workflow_id)             failed -> pending, keeping recorded steps      (G7)
recorded_from(lease, index)           first step the code no longer calls            (G10)
begin_sleep(lease, step, duration)    -> Done | Waiting; the run keeps its lease      (G8)
send(to, topic, payload, key)         store a message; Duplicate if the key is known  (G9)
send_step(lease, step, to, ...)       the same as a recorded step                     (G9)
recv(lease, step, topic, timeout)     -> Done(message or timeout) | Waiting           (G9)
start_child(lease, step, child)       start a run as a recorded step                  (G13)
wait_run(lease, step, target, timeout) -> Done(result or timeout) | Waiting           (G13)
park(lease, steps)                    -> Parked | Ready; suspends a waiting run
set_queue(name, limits)               create a queue or change its limits             (G12)
get / list / history / queues         operator reads
```

**Waiting.** `recv`, `wait_run` and `begin_sleep` never suspend a run themselves: only the SDK knows whether other branches still have work. When none has, it calls `park` with the steps that wait. `park` looks again in the same transaction that gives the lease back. Without that, a message arriving between the last `recv` and the suspension would wake nobody. A stored message and a finished run wake the parked runs that wait for them, in the transaction that stores them.

**A step that says "not yet"** (D214) waits like a parallel sleep: `postpone_step` stores a deadline in `waits` and leaves the run its lease, so other branches go on, and the SDK parks the run when none can. A replay can come before the deadline, for instance when a message wakes another branch. So the SDK asks `postponed_until` before it executes a step.

**Queues** are enforced inside `claim`, in one transaction with handing out the lease, so they hold over all processes. A run counts as running while it has a lease, even an expired one: its worker may still be alive.

**Sleeps and retries are suspensions.** Both store a deadline on the run (`wake_at_ms`) and give the lease back; `claim` skips a run whose deadline is still ahead and clears it when it hands the run out. So waking up is just becoming claimable again, and no deadline can fire early, whatever happens to the worker that set it. A sleep is recorded as the step's checkpoint at once (its payload is the deadline), so a replay passes straight through it. A failed step has no checkpoint until it succeeds or its retry budget is spent; its failure count is stored in `step_failures`, so a crash can't reset the budget. That is `sleep`, for code with a single line of steps. Parallel branches use `begin_sleep`, a wait with nothing but a deadline: its checkpoint is written when the deadline has passed (see *Waiting*).

A typical run, from the SDK's point of view: `claim` a run, call the user's
function, and for every step call ask the core for a checkpoint
(`lookup_step`); if there is none, run the step and `record_step` the
outcome; finally `complete`. Renew the lease well before it expires.

**Recovery is lease expiry.** A crashed worker stops renewing; its lease
expires; the next `claim` hands the run to another worker with a higher
attempt number. That number is a fencing token: every write under a lease
checks it in the same transaction, so the old worker can never write again,
whatever any clock says.

**A run that keeps killing its worker is given up.** Each takeover of an
expired lease is counted, and the count returns to zero when a step, a sleep or
a step failure is recorded. After `max_recoveries` (default 20) takeovers in a
row, the next `claim` that finds the lease expired fails the run instead.

## Payloads are opaque

Inputs, outputs and step results are stored as **opaque bytes plus an
encoding tag** (for example `json`). The core never parses them; the SDK
chooses the serialization (Python: JSON). A payload over `max_payload_bytes`
(default 2 MiB) is refused with `PayloadTooLarge` and nothing is recorded;
large data should be stored elsewhere and referenced.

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

## Async story

Decided in M2: the Rust core is synchronous (its calls block until the
transaction commits) and runs SQLite on its own threads. SDKs expose async
APIs (Python `asyncio`, Node promises) by running core calls off the event
loop. This avoids forcing the tokio runtime on users and keeps the FFI
simple.

## Determinism traits

Deterministic simulation testing only works if nothing in the engine reads
real time or real randomness behind the simulator's back. So all of it goes
through two traits in `belaydb-core`:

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

- `belaydb-core` reaches the outside world only through `belaydb-storage` and the two traits.
- No `unsafe` code (`unsafe_code = "forbid"` for the whole workspace). The
  only planned exception is the fault-injecting VFS, which will need a written
  justification.
- No network calls, no logging of payloads, and no telemetry, except to
  [your own OpenTelemetry](telemetry.md) if you ask for it.
- SQLite is bundled (compiled into the engine) so every platform runs the
  same tested SQLite version, not whatever the operating system ships.

## Crate layout

Crates are named `belaydb-*`.

| Path | Purpose | State |
|---|---|---|
| `crates/belaydb-core` | `Engine` state machine, `Clock`, `RandomSource` | Done (M2) |
| `crates/belaydb-storage` | SQLite schema, migrations, writer thread, readers | Done (M1) |
| `crates/belaydb-sim` | Deterministic simulator | Done (M3, M4); a fault-injecting VFS is planned |
| `crates/belaydb-cli` | Operator command line, published as the crate `belaydb`, also built into the Python wheel | Done (M6) |
| `crates/belaydb-crashtest` | Real-process kill loop and power-loss test: acknowledged calls survive | Done |
| `sdk/python` | PyO3 bindings and Pythonic API | Done (M5) |
| `sdk/typescript` | napi-rs bindings and TypeScript API | Done (M9), not on npm yet |
| `spec/` | Guarantees spec (optionally a TLA+ model later) | Draft v1 |
| `docs/` | This book | — |

Benchmarks and their method are in `crates/belaydb-bench` and `bench/`.
