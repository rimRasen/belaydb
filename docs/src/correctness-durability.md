# Evidence: crashes and power loss

What was done to the file and the process, with numbers. [Back to the report](correctness.md).

## Durability under process crash and power loss

**Claim tested:** once `start_workflow`, `record_step` or `complete` has
returned, its effect survives a crash: G1 (durable start), G3 (checkpoint
durability), and that a completed run stays completed (G7).

**Method.** A separate process (`crash-writer`) runs whole workflows through
the engine from four threads at once, so writes are grouped into shared
transactions (group commit). It prints one line per call, only after the call
returned. The test kills it at a seeded random moment (SIGKILL /
TerminateProcess), reopens the database, and checks that every printed start,
step and completion is there with exactly the right bytes, and that
`PRAGMA integrity_check` passes. The right bytes are computed by the test, not
reported by the writer. The next process takes over the runs that the killed one
left unfinished.

| Fault | How it is simulated | Test | Result |
|---|---|---|---|
| Process crash | Kill the writer; the OS cache survives | `crash_loop.rs` (every CI run, Linux/macOS/Windows) | 700 kills in three seeded runs on Windows: all 148,802 acknowledged calls intact |
| Power loss | Kill the writer, then [LazyFS](https://github.com/dsrhaslab/lazyfs) drops every write that was not fsynced (`lazyfs::clear-cache`) | `power_loss.rs` (`power-loss` workflow, Linux) | **All 27,207 acknowledged calls** (6,339 starts, 14,872 steps, 5,996 completions) **intact after 100 simulated power cuts** with `synchronous=FULL` (CI run 50897994187, 2026-12-21) |

**Negative control.** The same power-loss loop with `synchronous=NORMAL`,
which does not fsync each commit, **must** lose calls; the workflow fails if
it doesn't. In the run above it lost acknowledged calls in 30 of 30
iterations. This shows the harness can see lost writes, so the passing `FULL`
result is evidence, not an artefact of a test that cannot fail. Five bugs
planted in the writer (acknowledging too early, or storing wrong bytes) were
each caught as well.

**Messages and children (since 2026-12-22, G9 and G13).** Each writer also starts
families of runs: a parent starts a child, takes one message from outside and
one from the child, and waits for the child's result. After every crash, the
test checks more than the acknowledged calls. A step that starts a child, or
sends or takes a message, must be there together with its effect or not at
all; no message may be there twice; and no parked run may wait for something
that has already arrived. 300 process kills on Windows: 26,046 acknowledged
calls intact, among them 1,460 messages sent from outside and 1,485 children.
Three bugs planted in the engine (taking a message and recording it in two
transactions, no second look while parking, a message that wakes nobody) were
each caught. The power-loss row above is from before this addition. With it,
all 16,203 acknowledged calls were intact after 100 simulated power cuts,
among them 904 messages from outside and 918 children (CI run 51017294893,
2026-12-22); the negative control lost calls in 30 of 30 iterations.

**Transactional steps (since 2026-12-22, G5).** Every other run now has steps that
also insert a row into a table of the user and add one to a counter there. No
constraint would hide a second execution. After every crash the rows must be
exactly those of the recorded transactional steps, and the counter must equal
their number. 300 process kills on Windows: 25,710 acknowledged calls intact,
2,013 of them transactional steps. 100 simulated power cuts: 26,623
acknowledged calls intact (CI run 51058851535; transactional steps among them,
but not counted separately); the negative control lost calls in 30 of 30
iterations. Planted for comparison: with the row and the checkpoint in two
transactions, the test failed within the first kills (540 steps, 543 rows). 11
bugs planted in the storage layer and the engine were each caught by their
unit tests.

**Power cuts while a database is opened (since 2026-12-28).** The runs above
nearly always cut the power long after the database was opened. Opening is one
short, fixed sequence of writes, so `power_loss_open.rs` tries every point of
it: a small program opens a database, starts three runs and closes it, and
LazyFS dies after each write, before each fsync and after each fsync, one after
the other. There are four ways to start: no file, a file of 0.1.0, a file of
0.2.0, and a file of 0.2.0 whose process had died, so that a change was still in
the log. After each cut, the upgrade must be there completely or not at all;
the database must open again and then have exactly the schema and rows of an
undisturbed upgrade; and every start that was confirmed must be there. 467 power cuts, 216 of
them before the upgrade was on the disk: nothing lost, nothing half done
(run by hand on Linux, 2026-12-28). *Negative control:* with `synchronous=NORMAL`, 93 of 433 cuts lost confirmed runs. Two
bugs planted in the upgrade (no transaction around it; the version number
saved before the changes) were each caught.

**Torn writes (since 2026-12-28).** A real disk may keep any part of what was not
fsynced. `power_loss_torn.rs` uses LazyFS's `torn-op` (only some parts of one
write reach the disk) and `torn-seq` (of the writes since the last fsync a later
one does, an earlier one doesn't), and cuts the power at that moment.

- *Opening:* every write of the four openings above was torn in three ways, plus
  sequences: 1,563 torn writes and 80 torn sequences, with the same checks.
  Nothing lost, nothing half done.
- *Work:* `crash-writer` on one growing database, with a random tear in the log or
  in the database file each time, and all checks of the kill test. 60 power cuts, 59
  of them with a tear (44 in the log, 15 in the database file): more than 6,000
  acknowledged calls, all intact (by hand on Linux, seed 1798455105484998687).

*Negative control:* 12 writes to the database file were torn, and then the log that
repairs them was taken away. In 6 cases the database was then damaged, and the
same checks noticed it. With the log, all 12 were fine. With `synchronous=OFF` planted in the
storage layer, both torn-write tests failed.

**Before 2026-12-21** these tests inserted rows through the storage layer and
never called the engine. That version had 93,169 acknowledged writes survive
100 power cuts (CI run 50515570410, 2026-12-19).

**Not covered yet**, stated so nobody reads more into the result:

- **Disks that lie about fsync** (assumption A1). LazyFS models an honest
  disk. A drive or VM that acknowledges fsync early can lose acknowledged
  writes, and no test here can detect that.
- **Directory entries.** A new file is lost if the *folder* is not fsynced as
  well. SQLite does that when it first syncs a new journal or `-wal` file, and
  the database file is in the same folder. That is from reading its source
  (3.55.0, `unixSync`). LazyFS creates and deletes files at once (read in its
  source, 0.3.1), so no test shows it, not even the ones that create a database.
- **Every way to tear.** One write or one sequence is torn per power cut, in one
  file, in halves or quarters. LazyFS sees a write that crosses a 4 KiB boundary
  as two. Several files torn at once, or a disk that damages data next to
  the write, are not simulated.
- **Several processes while opening.** The power is cut while one process opens
  the database, not while several create or upgrade it together.
- **macOS and Windows** power loss. LazyFS is Linux only.
- **Other engine calls.** Sleeps (but see `test_sleep_crash.py` for kills), retries, cancellation, parallel branches,
  queues and timeouts of waits are not part of the crash workload. They commit through the same writer, and
  the simulator covers their logic, but it does not simulate power loss.

**Rerun it.** Locally on Linux with LazyFS mounted (see the
`power-loss` workflow for the exact setup):

```text
LAZYFS_MOUNT=... LAZYFS_FIFO=... LAZYFS_FIFO_COMPLETED=... \
POWERLOSS_ITERATIONS=100 POWERLOSS_SEED=<seed> \
cargo test -p belaydb-crashtest --test power_loss -- --ignored --test-threads=1
```

Each run prints its seed. The seed fixes how long each writer runs before
the cut; exactly which instruction the cut lands on depends on the OS
scheduler, so a seed narrows a failure down but cannot replay it exactly.

The tests for opening and for torn writes mount LazyFS themselves and only need
its executable. The cuts while opening are the same every time; the torn writes
during work have a seed (`TORN_SEED`, `TORN_ITERATIONS`).

```text
LAZYFS_BIN=.../lazyfs/build/lazyfs cargo test -p belaydb-crashtest \
--test power_loss_open --test power_loss_torn -- --include-ignored
```

## Other ways to lose data

**A second copy of SQLite in the process (found 2026-12-22).** On Linux and
macOS, reading the file with Python's `sqlite3` in the process that runs
belaydb could lose acknowledged calls and damage the file, also with 0.1.0.
Measured on Linux, with four threads writing, one such read, then `kill -9`,
400 trials each: 0.1.0 lost calls in 284 trials and left 21 damaged files; the
current code lost nothing and damaged nothing. In a harder test, which opened
the file in an endless loop (196,942 times in 200 trials, half of them with two
writing processes), no file was damaged, but 4 trials lost 23 of 374,272
acknowledged calls. So it remains forbidden (assumption A7). Not covered:
writing with the second copy, and macOS, where belaydb only notices that its
log was deleted and then refuses every call. Tests: `presence.rs` and
`wal_replaced.rs` in `belaydb-storage`, `test_second_sqlite.py`.

**Damaged database files.** A seeded test (`corruption.rs`) damages a valid
database (flipped bytes, overwritten ranges, truncation, lost or swapped pages)
and then calls every engine operation. Each call must return a result or an
error, never panic or hang. 30,000 damaged files on six seeds: 23,216 still
opened, 92,650 calls returned an error, no panic, no hang. This does **not**
show that damage is always noticed: SQLite has no page checksums, so a flipped
byte inside a payload can be read back as a different value.

**Backups (2026-12-22).** Not a guarantee, but measured: an application and
Litestream 0.5.21 were killed at the same moment on Linux, 17 times, with a copy
in a local folder. The restored file was always sound and at most 2.3 seconds
behind. In the nine cases where this was compared run by run, only the newest
runs were missing. After four orderly stops nothing was missing. `scripts/check_litestream.py` repeats this.
