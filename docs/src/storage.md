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
5. **Check ownership and migrate** the schema (see [Database schema](storage-schema.md)).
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
`operations`, `largest_batch`, `failed_batches` and `wal_truncations`.

## WAL size

SQLite copies the WAL back into the database file from time to time (a
*checkpoint*) and then reuses the WAL from its start. While some reader still
uses an old snapshot it can't start over, so the file grows, and it never
shrinks again by itself. After each batch the writer therefore looks at the
file's size. Over `max_wal_bytes` (default 64 MiB) it runs a checkpoint that
also cuts the file back to zero. If a reader is in the way, it gives up after
50 ms and tries again once the WAL has grown by another `max_wal_bytes`, so a
slow reader never stalls writes for long. `Store::wal_bytes()` reports the
size.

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

## Refusals

Some setups would silently void the durability guarantees. The engine
refuses them at open time rather than accept them quietly (G11):

| Situation | Result |
|---|---|
| Windows UNC path (`\\server\share\...`, `\\?\UNC\...`) | `UnsupportedLocation` |
| Linux network file system, detected by `statfs` magic number: NFS, SMB, CIFS, SMB2, AFS, kAFS, Ceph, 9p, Lustre, GPFS | `UnsupportedLocation` |
| macOS/BSD network file system, detected by `statfs` type name: `nfs`, `smbfs`, `afpfs`, `webdav`, `cifs`, `ftp` | `UnsupportedLocation` |
| File belongs to another application, or is non-empty and unmarked | `ForeignDatabase`; the file is left as it was, byte for byte |
| Schema version newer than this engine | `SchemaTooNew` |
| SQLite will not enter WAL mode | `WalUnavailable` |
| `synchronous=NORMAL` | Opens, with a warning |
| Store used in a process forked after it was opened | `Forked`, on every read and write |
| `-wal` file deleted or replaced while open (Linux, macOS) | `WalReplaced`, on every read and write, and on opening the file again before the old store is closed |

Detection of network file systems is **best effort**. Known gaps:

- Network drives mapped to a drive letter on Windows (for example `Z:`) are
  not detected yet.
- FUSE file systems are deliberately allowed, because the planned power-loss
  tests run on LazyFS, which is a FUSE file system.

## The user's SQL

`Store::transaction` gives out a write transaction that is driven from another
thread, one statement at a time; `Store::query` runs a statement on a read
connection (D164 to D168). An open transaction is alone in its batch. Its owner
may take `max_transaction` (4 s) in total between statements. An SQLite
authorizer, switched on only while a statement of the user runs, keeps it away
from the engine's tables, from transaction control and from the settings. The
engine's names are therefore reserved: the tables above, and everything that
starts with `belaydb_`, which all new engine tables must.

## Errors

`StoreError` variants: `Sqlite`, `Busy`, `Io`, `UnsupportedLocation`,
`ForeignDatabase`, `SchemaTooNew`, `WalUnavailable`, `TransactionFailed`,
`WriterStopped`, `OperationPanicked`, `Forked`, `WalReplaced`, and for the
user's SQL `Sql`, `TransactionTooLong`, `TransactionOver`, `InsideTransaction`. Only `Busy` is reported as retryable
(`is_retryable()`). SQLite "busy" and "locked" errors are both mapped to
`Busy`.

## Not done yet

- Torn-write faults and a power cut during open; see the
  [correctness report](correctness.md).
