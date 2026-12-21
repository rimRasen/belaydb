# Storage design

The storage layer is the `belaydb-storage` crate (milestone M1, done). It owns
the SQLite file: opening it safely, the schema, and every write and read.
Everything on this page describes the code as it is today; the rationale is
logged in `DECISIONS.md` (D19–D31).

The public surface is small:

- `Store::open(StoreConfig)` opens or creates the database.
- `Store::write(f)` runs a closure on the single writer thread, inside a
  transaction, and returns once that transaction is committed.
- `Store::read(f)` runs a closure on a read-only connection inside a snapshot.
- `Store::warnings()`, `Store::stats()`, `Store::path()`,
  `Store::sqlite_version()`.

## Opening a store

`Store::open` does these things in order; any failure stops it:

1. **Resolve the path** to an absolute path.
2. **Refuse unsafe locations** (see [Refusals](#refusals)).
3. **Create the file owner-only.** The engine creates the file itself, with
   mode `0600` on Unix, so it is private from the first byte. Checkpoints can
   contain secrets (API responses, user data). SQLite gives the `-wal` and
   `-shm` files the same permissions as the main file. (On Windows the file
   gets the directory's default permissions.)
4. **Open the writer connection**, apply the [pragmas](#pragmas), and switch to
   WAL mode. If SQLite will not enter WAL mode, opening fails
   (`WalUnavailable`).
5. **Check ownership and migrate** the schema (see [Schema](#schema)).
6. **Start the writer thread.**

## Configuration

`StoreConfig::new(path)` gives these defaults:

| Field | Default | Meaning |
|---|---|---|
| `synchronous` | `Full` | Durability level; `Normal` is allowed with a warning |
| `busy_timeout` | 5 s | How long to wait for another process's lock before failing with `Busy` |
| `max_batch` | 256 | Most writes grouped into one transaction |
| `max_readers` | 4 | Most idle read connections kept for reuse |

## Pragmas

Applied to every connection (writer and readers):

| Pragma | Value | Why |
|---|---|---|
| `synchronous` | `FULL` (2) by default, or `NORMAL` (1) | `FULL` fsyncs on every commit, which guarantees G1 and G3 need under power loss |
| `foreign_keys` | `ON` | SQLite leaves foreign keys off unless asked; the schema relies on them |
| `fullfsync` | `ON` | On macOS a plain fsync only reaches the drive's cache; this uses `F_FULLFSYNC`. No effect elsewhere |
| `checkpoint_fullfsync` | `ON` | The same for WAL checkpoints |
| busy timeout | `busy_timeout` from the config | Wait for locks held by other processes instead of failing at once |

Writer only: `journal_mode = WAL` (checked; see above).

Readers only: `query_only = ON`, so an accidental write through a read
connection fails instead of bypassing the writer thread.

With `synchronous=NORMAL`, `Store::warnings()` returns
`OpenWarning::SynchronousNormal`: recently committed workflows and steps may
be lost on power loss, and G1/G3 then hold only for process crashes. The
store returns warnings instead of logging them because the engine has no
logging dependency; the SDK decides how to show them. Under guarantee G11
they must never be silently dropped.

## The writer thread and group commit

SQLite allows only one writer at a time. Rather than many threads competing
for the lock, **one thread owns the only write connection** and every write
is sent to it through a queue.

```text
 caller A --\                         +-------------------------------+
 caller B ----> bounded queue ------> | writer thread                 |
 caller C --/   (4096 entries)        |  1. take every queued job     |
                                      |     (up to max_batch)         |
                                      |  2. BEGIN IMMEDIATE           |
                                      |  3. run each job in its own   |
                                      |     SAVEPOINT                 |
                                      |  4. COMMIT (one fsync)        |
                                      |  5. answer every caller       |
                                      +-------------------------------+
```

How a batch works:

1. The thread blocks until at least one write is queued, then also takes
   every write **already** in the queue, up to `max_batch`. It never waits to
   collect more. So an idle system adds no latency, and the writer needs no
   clock or timer at all, which keeps it compatible with the determinism rule.
2. `BEGIN IMMEDIATE` takes the write lock up front. If another process holds
   it beyond the busy timeout, the whole batch fails at this point, before any
   operation runs, and each caller gets `Busy` (retryable).
3. Each operation runs inside its own savepoint (see below).
4. One `COMMIT` covers the whole batch, so one fsync is shared by every write
   in it. That is the throughput win.
5. Only after the commit returns is each caller answered. Nobody is told
   "done" before their data is durable. If the commit fails, every caller
   whose operation had succeeded gets an error; a failed commit that leaves
   the transaction open is rolled back.

The queue is **bounded** (4096 entries). When it is full, callers block: a
flood of writes applies back-pressure instead of growing memory without
limit.

`Store::stats()` exposes counters for observing this: `batches`,
`operations`, `largest_batch` and `failed_batches`.

## Savepoints: one bad write does not spoil the batch

Several unrelated callers share one transaction, so a failure in one must not
undo the others. Each operation therefore runs between `SAVEPOINT op` and:

- `RELEASE op` if it returned `Ok`: its changes stay in the transaction;
- `ROLLBACK TO op; RELEASE op` if it returned an error **or panicked**: only
  its own changes are undone, and its caller gets its own error
  (`OperationPanicked` for a panic). The rest of the batch still commits.

Panics are caught on the writer thread, so a panicking operation does not
kill the writer.

**Poisoned batches.** An operation must not run `BEGIN`, `COMMIT` or
`ROLLBACK` itself (savepoints are fine). If one does, the writer detects it
(the connection is back in autocommit mode), rolls back the whole batch, and
every caller in it gets `TransactionFailed`. The same happens if a savepoint
statement itself fails. The writer thread keeps running for the next batch.

## Reads

`Store::read(f)` runs on the **calling** thread; it never waits for the
writer. It takes an idle connection from the pool (or opens a new one),
starts a read transaction so every query inside `f` sees one consistent
snapshot, runs `f`, then ends with `ROLLBACK`. Ending promptly matters: an
open read snapshot holds back WAL checkpoints.

Up to `max_readers` idle connections are kept. A connection whose closure
panicked is dropped, never reused.

## Shutdown

Dropping the `Store` stops accepting writes, lets the writer finish
everything already queued, and waits for it. Every acknowledged write is
therefore committed before the store is gone. When the last connection
closes, SQLite checkpoints the WAL.

## Schema

**Ownership.** Every database the engine creates has
`PRAGMA application_id = 0x44455831` (ASCII `DEX1`). On open:

- an unmarked file is accepted only if it is completely empty, and is then
  marked;
- a file with another application ID, or an unmarked file with content, is
  refused (`ForeignDatabase`), so the engine never migrates someone else's
  database by accident.

**Versioning.** `PRAGMA user_version` holds the schema version. Migrations
only go forward. Each migration runs in the same transaction as its version
bump, so a crash mid-migration leaves the previous version intact. The whole
migration runs under `BEGIN IMMEDIATE`, so two processes opening the same new
file cannot both run it: the second waits, then sees the new version and does
nothing. A file written by a newer engine is refused (`SchemaTooNew`), never
"downgraded". Released migrations are never edited; changes are appended.

**Schema v1** (all tables `STRICT`, so SQLite enforces column types):

`workflows`: one row per run.

| Column | Notes |
|---|---|
| `id` | Workflow ID, primary key |
| `name` | Workflow function name |
| `status` | `pending`, `completed`, `failed` or `cancelled` (CHECK constraint) |
| `input`, `input_encoding` | Opaque payload and its encoding tag |
| `output`, `output_encoding` | Opaque result and its encoding tag |
| `attempt` | Non-negative counter |
| `lease_owner`, `lease_expires_at_ms` | Both set or both null (CHECK constraint) |
| `created_at_ms`, `updated_at_ms` | Wall-clock milliseconds |

Index `workflows_by_status_lease (status, lease_expires_at_ms)` serves "find
runnable work".

There is deliberately **no `running` or `sleeping` status**. A pending
workflow with an unexpired lease is running; one with a timer row is
sleeping. Fewer stored states mean fewer contradictory combinations to get
wrong.

`steps`: one row per **finished** step. The row *is* the checkpoint (G3): a
step without a row has not finished.

| Column | Notes |
|---|---|
| `workflow_id`, `branch`, `idx` | Primary key; `branch` is `''` for the main line or a path such as `1.0` for a parallel branch (schema v3); `idx >= 0`; deleting the workflow deletes its steps |
| `name` | Step name, used for divergence detection (G10) |
| `outcome` | `ok` or `err` |
| `payload`, `encoding` | Opaque result or error, and its encoding tag |
| `attempts` | At least 1 |
| `finished_at_ms` | Wall-clock milliseconds |

`timers`: suspended runs (durable sleeps and retry delays). A run is not claimable while it has a timer in the future.

| Column | Notes |
|---|---|
| `workflow_id`, `branch`, `idx` | Primary key; deleting the workflow deletes its timers |
| `wake_at_ms` | Wall-clock deadline, indexed by `timers_by_wake` |

`step_failures` (schema v2): failure counts of steps waiting to be retried.

| Column | Meaning |
|---|---|
| `workflow_id`, `branch`, `idx` | Primary key |
| `name` | Step name, checked for divergence like a checkpoint's |
| `failures` | Failed executions so far (≥ 1) |
| `last_error`, `last_error_encoding` | The most recent error payload |
| `updated_at_ms` | Time of the last failure |

A row exists only between a step's first failure and its final outcome (success or giving up), when it is deleted.

`steps` and `timers` are `WITHOUT ROWID` tables, stored directly in
primary-key order.

## Refusals

Some setups would silently void the durability guarantees. The engine
refuses them at open time rather than accept them quietly (G11):

| Situation | Result |
|---|---|
| Windows UNC path (`\\server\share\...`, `\\?\UNC\...`) | `UnsupportedLocation` |
| Linux network file system, detected by `statfs` magic number: NFS, SMB, CIFS, SMB2, AFS, kAFS, Ceph, 9p, Lustre, GPFS | `UnsupportedLocation` |
| macOS/BSD network file system, detected by `statfs` type name: `nfs`, `smbfs`, `afpfs`, `webdav`, `cifs`, `ftp` | `UnsupportedLocation` |
| File belongs to another application, or is non-empty and unmarked | `ForeignDatabase` |
| Schema version newer than this engine | `SchemaTooNew` |
| SQLite will not enter WAL mode | `WalUnavailable` |
| `synchronous=NORMAL` | Opens, with a warning |

Detection of network file systems is **best effort**. Known gaps:

- Network drives mapped to a drive letter on Windows (for example `Z:`) are
  not detected yet.
- FUSE file systems are deliberately allowed, because the planned power-loss
  tests run on LazyFS, which is a FUSE file system.

## Errors

`StoreError` variants: `Sqlite`, `Busy`, `Io`, `UnsupportedLocation`,
`ForeignDatabase`, `SchemaTooNew`, `WalUnavailable`, `TransactionFailed`,
`WriterStopped`, `OperationPanicked`. Only `Busy` is reported as retryable
(`is_retryable()`). SQLite "busy" and "locked" errors are both mapped to
`Busy`.

## Not done yet

- WAL size monitoring and periodic checkpoints (planned for M10).
- Real crash and power-loss tests of this layer (planned for M3).
