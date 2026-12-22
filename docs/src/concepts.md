# Concepts

This page explains, from scratch, every term the rest of the docs rely on.
Each entry says what the thing is, then why it matters for this engine. No
prior knowledge of databases or distributed systems is assumed.

## Durable execution

Normally, if a program crashes halfway through a long task, everything it
was doing is lost and it starts again from the beginning (or not at all).

**Durable execution** means the runtime writes down progress as the program
goes. After a crash, the program is restarted and picks up where it stopped,
without redoing the work it had already finished.

Example: an AI agent that makes ten slow, paid API calls. Without durable
execution, a crash on call 8 means paying for calls 1 to 7 again. With it,
the results of calls 1 to 7 are read back from storage and only call 8 runs.

## Workflow

A **workflow** is the long-running function you write: "charge the card,
reserve the stock, send the confirmation". It is ordinary code with ordinary
control flow (`if`, loops). One execution of a workflow is called a **run**,
and each run has a **workflow ID** that you can choose.

## Step

A **step** is one unit of work inside a workflow whose result is worth
saving: an API call, an LLM call, a database query, a file download. Steps
are where the engine draws its lines. Code *between* steps may run again on
recovery; a *finished* step does not.

Each step call has a **step index**: its position in the run, counted from 0
in the order the workflow calls steps. When a workflow runs parts in
parallel, each parallel **branch** counts its own steps from 0. Branches
finish in any order, so one shared count would give their steps different
numbers on a replay.

## Checkpoint

A **checkpoint** is the saved record of a finished step: its position, its name,
and its outcome (the value it returned, or the error it raised). In this
engine a step's checkpoint is one row in the `steps` table; the row existing
*is* the proof that the step finished (see [Storage design](storage.md)).

## Recovery

**Recovery** is what happens on restart: find workflow runs that were not
finished and resume them.

This engine resumes by **re-running the workflow function from the top**.
Each time the function calls a step, the engine first looks for a checkpoint
at that step index. If there is one, it returns the saved outcome instead of
running the step again. If there is none, the step really runs. This
approach is called **step memoization** (as opposed to *event-sourced
replay*, used by Temporal). See [Architecture](architecture.md) for why.

## Idempotency

An operation is **idempotent** if doing it twice has the same effect as
doing it once. "Set the balance to 100" is idempotent; "add 10 to the
balance" is not.

It matters because of a gap no engine can close: a step can finish its work
(say, charge a card) and the process can crash *before* the checkpoint is
saved. On recovery the engine has no record of the step, so it runs it
again. If the step is idempotent, that is harmless.

An **idempotency key** is a unique ID you send along with an external call so
the other side can recognise and ignore a repeat. Many payment and messaging
APIs accept one. This engine gives every step a stable key derived from
(workflow ID, step index); the same step gets the same key on every attempt
(guarantee G4).

## At-least-once vs exactly-once

These describe how many times a step's *effect* happens.

- **At-least-once:** the effect happens one or more times. Never zero once the
  workflow completes, but possibly twice after a crash at the wrong moment.
- **Exactly-once:** the effect happens precisely once.

The honest truth: for effects *outside* the database (sending an email,
calling a payment API), exactly-once is impossible for any engine to promise
alone, because of the crash gap described above. What you can get is
at-least-once plus an idempotency key that the other system uses to drop
duplicates, which together behave like exactly-once.

Real exactly-once is possible in one case: when the step's only effect is a
write to the *same* SQLite database. Then the write and the checkpoint can be
committed in one transaction, so either both happen or neither does
(guarantee G5). That is what [transaction steps](transactions.md) are for.

## Transaction

A **transaction** groups several database changes so that they all take
effect together or not at all, even if the program crashes in the middle.
**Commit** makes the changes permanent; **rollback** throws them away.

A **savepoint** is a marker inside a transaction that lets you roll back just
the changes made since the marker, without abandoning the whole transaction.
The storage layer uses savepoints to keep one failing write from spoiling
the others committed with it.

## Determinism and divergence

Because recovery re-runs the workflow function from the top, the function
must call **the same steps in the same order** when given the same inputs and
the same step results. That property is called **determinism** (for workflow
code; step code can do anything).

Things that break it: reading the clock or generating random numbers directly
in the workflow (instead of inside a step), iterating over an unordered
collection, or deploying changed workflow code while runs are in flight.

When a resumed run calls a different step than the one recorded at that
index, the run has **diverged** from its history. Silently returning the old
step's result to the new step would corrupt data. This engine records each
step's name and a fingerprint (hash) of its arguments next to its index, and
raises a divergence error on a mismatch (guarantee G10). To change workflow
code while runs are unfinished, see [Changing workflow code](changing-code.md).

## WAL (write-ahead log)

SQLite can keep its journal in several ways. In **WAL mode**, a change is
first appended to a separate file (`yourdb.sqlite-wal`) and copied into the
main database file later, in a step called a **checkpoint** (a WAL
checkpoint, unrelated to step checkpoints above).

Why it matters here: in WAL mode, readers do not block the writer and the
writer does not block readers, and a commit only has to append to one file.
The engine always uses WAL mode.

One catch: a reader that keeps a transaction open for a long time can stop
WAL checkpoints from completing, so the `-wal` file keeps growing.

## fsync

When a program writes to a file, the operating system usually keeps the data
in memory and writes it to disk later. If the power fails first, the write
is lost even though the program was told it succeeded.

**fsync** is the system call that says "do not return until this data is
really on the disk". It is slow (often milliseconds), and it is the only
thing that makes a write survive power loss.

SQLite's `synchronous` setting controls when it fsyncs:

- `FULL` (this engine's default): fsync on every commit. A commit that
  returned survives power loss.
- `NORMAL`: in WAL mode, fsync only at WAL checkpoints. Survives the process
  crashing, but the last commits can be lost if the power fails. The engine
  allows it, with a warning.
- `OFF`: no fsync. The engine does not offer it.

Some disks and virtual machines acknowledge fsync without actually
persisting the data. No software can fix that; the guarantees state it as an
assumption (A1).

## Group commit

Because fsync is slow, doing one per write limits throughput. **Group
commit** collects several pending writes, commits them in one transaction
with one fsync, and only then tells each writer "done". Nobody is answered
before their data is durable, but many writers share the cost of one fsync.

## Lease

When several worker processes share one database, two of them must not run
the same workflow at the same time. A **lease** is a time-limited claim
stored in the database: "worker 7 owns workflow X until 12:00:30".

The owner keeps renewing its lease while it works (a **heartbeat**). If the
worker crashes, it stops renewing; once the lease expires, another worker may
take the workflow over and recover it. Leases depend on clocks, which is why
the guarantees state an assumption about clock jumps (A4) and the single-owner
guarantee (G6) holds only under it.

## Wall-clock vs monotonic time

- **Wall-clock time** is the date and time of day. It is meaningful across
  restarts, so it is what gets stored (timer deadlines, lease expiry). It can
  jump forward or backward when the clock is corrected or a laptop wakes up.
- **Monotonic time** only ever moves forward, but it means nothing after a
  restart. It is good for measuring durations inside one process.

The engine reads both only through its `Clock` trait (see
[Architecture](architecture.md)).

## Durable timer (durable sleep)

A workflow can sleep ("wait 3 days, then send a reminder"). A **durable
timer** stores the wake-up time in the database, so the sleep survives
restarts: the process can be stopped for the whole three days and the
workflow still wakes up afterwards (guarantee G8).

## Deterministic simulation testing (DST)

Crash bugs usually depend on unlucky timing, which makes them rare and hard
to reproduce. **Deterministic simulation testing** runs the whole system with
a fake clock, a fake disk and a scheduler whose every choice comes from one
random **seed**. The test then injects faults (crashes, power cuts, clock
jumps) at random points.

Because everything is driven by the seed, a failing run can be replayed
exactly by running the same seed again. That turns "it failed once in CI" into
a bug you can step through. For this to work, the engine must never read the
real clock or real randomness directly, which is why that rule is enforced
from day one.

Related techniques planned for this project:

- **Fault-injecting VFS.** SQLite reads and writes files through a pluggable
  layer called a VFS. A test VFS can record writes and, on a simulated power
  cut, keep only data that was fsynced, which tests durability against real
  SQLite.
- **History checker.** Tests log every operation; a checker then verifies the
  log against the guarantees (for example "no step ran again after its
  checkpoint was recorded").
