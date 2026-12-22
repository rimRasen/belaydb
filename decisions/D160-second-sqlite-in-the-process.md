# Decisions D160 onward: a second copy of SQLite in the process (2026-12-22)

Index and rules: [`DECISIONS.md`](../DECISIONS.md).

**D160. The problem, and assumption A7.** Found when the upgrade test first ran on Linux: it read the file with Python's `sqlite3` while the engine had it open. POSIX file locks belong to the process, so the second copy of SQLite doesn't see the engine's, and when it closes the file the kernel drops them all. The copy then acts as if it were alone: on opening it empties the index of the log (`-shm`), on closing it deletes the log (`-wal`). Everything acknowledged after that is lost in a crash, and the file can be damaged. It breaks G1 and G3 silently, also in 0.1.0, so it was documented at once as assumption A7. It affects how G5 (transactional steps) can be offered to Python: not through the user's own `sqlite3` connection.

**D161. Prevented on Linux with locks the other copy can see; noticed elsewhere.** Three parts, all in `belaydb-storage`:

1. *Presence* (`presence.rs`, Linux). "Open file description" locks also conflict with POSIX locks of the same process, and only closing their own handle drops them. Each open database has such a read lock on the two places SQLite looks at: the shared range of the database (nobody can delete the log) and the "dead man's switch" of the `-shm` (nobody empties the index). Other processes see nothing new, since our connections hold the same read locks there. They are given up just before the last connection closes, so that SQLite still tidies up. The handles are shared by all stores of the process and closed after the last connection, because closing any handle drops the process's POSIX locks.
2. *Write lock* (same file). The other copy's close also drops SQLite's write lock in the middle of a transaction, and another process then writes at the same time. So belaydb's processes also exclude each other with a lock of this kind around each batch, on a byte SQLite doesn't use. SQLite's own locks are still taken. If it can't be had within the busy timeout, SQLite's lock alone decides: a forked child can keep the lock of a parent that died while writing, and that must not stop everyone.
3. *Guard* (`wal_guard.rs`, all Unix). `Store::open` remembers device and inode of the `-wal`. While our writer connection is open they can't change in normal use. They are compared before `BEGIN`, after `COMMIT` before anyone gets an answer, and around every read. After a mismatch every call fails with `StoreError::WalReplaced` (Python: `DatabaseReplacedError`; a worker ends with it), the orphaned log is never copied into the database, and the file can't be opened again in this process until the old store is closed.

A store that closes marks its guard as closed, under the lock that opening takes too. Without that, a store opened in the same moment took the regular deletion of the log for damage (found by CI on Linux, 2026-12-22; test `g11_no_false_alarm_while_another_store_closes`).

The guard alone was the first plan, and measuring showed that it isn't enough: the other copy spends milliseconds copying the log before it deletes it, and it empties the index long before that. Linux, four threads writing without a pause, one foreign open and close, then `kill -9`, 400 trials each:

| | trials with lost calls | damaged files |
|---|---|---|
| 0.1.0 | 284 | 21 |
| guard only | 144 | 37 |
| all three | 0 | 0 |

With a foreign open and close in an endless loop, 100 trials with two writing processes: 91 damaged files without the write lock, 0 with it.

**Why A7 stays.** In that endless loop (196,942 foreign opens in 200 trials) 4 trials still lost 23 of 374,272 acknowledged calls. Probably the other copy found the index half written and rebuilt it while we were writing; that needs SQLite's own write lock to be visible, which only a VFS of our own could do. A foreign *write* in the same process isn't prevented either. And macOS has only the guard: it has the same locks, but `nix` doesn't offer them there and we use no `unsafe`.

Rejected: only documenting it; an own VFS (needs `unsafe`); repairing by copying the orphaned log back (another process may have written since); a lock on SQLite's write byte itself (it would conflict with our own connection).

**D162. The process-kill test goes on until every kind of call was seen.** On a slow Windows machine in CI, 15 short lives produced no example of one kind, and the test failed its own coverage check without having found a loss. It now adds more kills, up to ten times as many. Rejected: dropping the coverage check (a test that never saw a kind proves nothing about it); just running CI again.

**D163. Opening waits when several processes create one database together.** SQLite returns "busy" at once where waiting could be a deadlock, and switching a new file to WAL is such a case: of four processes, about 30% of the opens failed (also in 0.1.0). `Store::open` now starts over until the busy timeout is used up, which is safe because nothing was handed out yet and migrations are transactions. The ownership check reads its three values in one transaction; read one by one, a file that another process was just creating could look like someone else's. Test: `open_together.rs`, with real processes. Rejected: a lock file of our own (one more file to go stale); telling users to create the file first.
