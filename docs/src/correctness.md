# Correctness report

This page records what has been tested, how, what it found, and what it does
**not** cover. It grows with each milestone. Every result here comes from a
test in the repository that anyone can rerun; numbers are from the CI run
named next to them.

## 1. Durability under process crash and power loss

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
  (3.55.0, `unixSync`); LazyFS does not document whether it models this, so no
  test shows it for a brand-new database.
- **Torn and reordered writes.** `clear-cache` drops unsynced data cleanly.
  LazyFS can also tear individual writes (`torn-op`, `torn-seq`); those
  faults are not injected yet.
- **Crash during open.** In the power-loss runs no writer was cut before its
  first acknowledged write, so a power cut during open or the first migration
  was not exercised (the process-crash test does cover it).
- **macOS and Windows** power loss. LazyFS is Linux only.
- **Other engine calls.** Sleeps, retries, cancellation, parallel branches,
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

## 2. Engine logic under crashes, clock jumps and cancellation

**Claim tested:** G3, G6, G7, G10 and liveness at the engine layer.

**Method.** The seeded simulator (`belaydb-sim`) drives the engine with
simulated workers that crash at random points, including after a step's
side effect but before its checkpoint, plus forward clock jumps, lease
expiry and cancellation. A checker verifies every guarantee after every call,
and after a fault-free drain checks that every run finished with a history
matching its program. The same seed always replays the same run exactly.

**Result:** 1,000 seeds, 203,000 engine calls, 11,605 injected crashes, 8,409
writes fenced off from workers that had lost their lease, no violation.
Every CI run checks 40 seeds.

Since M4 the simulator also runs durable sleeps (including zero-length),
flaky steps with retry budgets, and backward wall-clock jumps. It checks G8 on
every claim (a suspended run is never handed out before its deadline),
checks that `next_wake_at` always equals the earliest pending deadline,
checks retry counts and backoff bounds, and checks that writes with a lease
given back on sleep, retry or completion are refused.

**Result (M4):** two independent batches of 1,000 seeds (1-1000 by the
agent that wrote the checks, 5001-6000 re-run separately): about 466,000
engine calls each, ~2,700 suspending sleeps, ~2,800 scheduled retries, ~540
retry budgets spent, ~9,600 backward clock jumps, ~8,500 refused stale-lease
writes, no violation. To show the checks can fail, deliberate bugs were
planted in the checker one at a time (a deadline recorded 1 ms late, a
claim at exactly the deadline treated as early, the wrong outcome for a
given-up step); each failed at the first seed.

**Messages, children and queues (M8: G6, G8, G9, G12, G13).** A second
simulator (`belaydb-sim`, module `flows`) runs random programs that send,
receive, wait with timeouts, sleep, start children, use queues with both kinds
of limits, and get cancelled, on workers that crash or keep a lost lease. Beside
the engine runs a small reference in memory that says what each call must
return: which runs a `claim` hands out, when the next deadline is, which
message a `recv` gets. Every answer must be equal, not just plausible.

**Result (2026-12-22):** 1,000 seeds, no disagreement: 6,717 children, 8,144 messages taken,
4,032 timeouts, 8,488 parked runs, 16,345 refused writes from lost
leases. Nine bugs planted in the
engine one at a time were all caught. At first two were not: a rate window one
millisecond short, and a message that wakes a sleeping run. The programs then got a
step that waits and sleeps at once, and a scenario test now looks one
millisecond before the window ends. Since parallel sleeps overlap, the programs
also sleep in two branches at once: 400 new seeds with 2,750 such sleeps, no
disagreement.

**Deleting runs (G14).** The same simulator also prunes at random moments, with
random ages, while workers hold runs that disappear. The reference decides for
itself which runs may go, and afterwards the runs that are left must be the
same. **Result (2026-12-22):** 1,000 seeds, 6,140 runs deleted, no disagreement.
Eleven bugs were planted in the deletion, one at a time. The scenario tests
catch all of them; one, a missing second check under the write lock, only since
a test retries a failed run at the same moment. Of the eight that change *which*
runs are deleted, the simulator finds five by itself. Not covered: killing a
process or cutting the power during a deletion. It is one SQLite transaction, like the
writes that are tested that way.

## 3. Model-based test of the engine API

**Method.** A small in-memory reference model of the guarantees runs the
same random sequence of operations as the real engine (start, claim,
renew, release, record, lookup, complete, cancel, sleep, fail with several
retry policies, time advancing and jumping backward, `next_wake_at`). Every
result is compared, and after every operation the stored state is compared
too: status, attempt and lease, full step history, failure counts and timers.

**Result:** 2,000 random cases with no disagreement. Six deliberate bugs
planted in the model one at a time (including "claim treats a timer due
exactly now as not due", "a retry keeps the lease" and "complete keeps the
timer") were each caught within 500 cases.

**Result (2026-12-21, schema v4):** the model now also covers the recovery
limit and retrying failed runs: 2,000 random cases with no disagreement. Five
bugs planted in the *engine* one at a time (limit off by one, progress not
resetting the count in two places, a retry that keeps the failed step, a lookup
that ignores a step waiting for its retry) were each caught. At first three of
them were not: random single operations almost never produce several crashes in
a row, so the generator now also emits such sequences. The same happened with
schema v5: a planted bug that ignored the arguments' fingerprint went unnoticed
until the generator also looked steps up again with other arguments. The simulator, run on
1,200 new seeds after the change, found no violation in 559,000 engine calls.

**Damaged database files.** A seeded test (`corruption.rs`) damages a valid
database (flipped bytes, overwritten ranges, truncation, lost or swapped pages)
and then calls every engine operation. Each call must return a result or an
error, never panic or hang. 30,000 damaged files on six seeds: 23,216 still
opened, 92,650 calls returned an error, no panic, no hang. This does **not**
show that damage is always noticed: SQLite has no page checksums, so a flipped
byte inside a payload can be read back as a different value.

**Nightly.** A scheduled workflow (`nightly.yml`) runs the simulator, the model
test, the damaged-file test and the crash loop with many more cases, on seeds
that change every night.

**Not covered yet (sections 2 and 3):** power loss inside the simulator
(planned: a fault-injecting SQLite file layer),
wake-up latency after a deadline (depends on the SDK's polling, M5).

## 4. Python SDK

**Method.** The public API is specified in writing (`sdk/python/API.md`)
before any code. One author implemented the SDK from it; a second author,
who never saw the implementation, wrote acceptance tests from it. Their tests
were run against the implementation only after both were finished.

**Result:** all 116 acceptance tests passed against the independent
implementation on the first run (162 Python tests in all, stable across six
repeated runs). The test author's list of ambiguities in the spec was used to
tighten it before the merge.

**Crash recovery (real processes).** A worker process runs a five-step
workflow with durable sleeps; each step writes to a side-effect log before
returning. The test kills the process at seeded random moments
(`Popen.kill()`) and restarts it until the run completes, then checks the
result, the recorded history, and that no step whose result was recorded ever
ran again (G3), with re-runs of unrecorded steps bounded by the number of
kills (G4). 20 seeds with 108 kills, after which 27 interrupted steps ran again:
all passed. (Until 2026-12-21 the workflow was so short that 20 seeds saw only 31
kills.) The README's quickstart is killed and restarted in the same way.

**Bugs these tests missed.** A code review on 2026-12-21 found two serious
bugs in the SDK that all 162 tests passed over. Both are fixed, each with a
regression test that failed before the fix:

- *Swapped results.* Steps of parallel branches shared one counter, so their
  positions depended on which branch was faster. On replay a branch could get
  another branch's result, with no error (it broke G3 and G10). The only test
  of `gather` had one step per branch.
- *A run that never finished.* If a lease expired while its step was still
  executing, the same worker could claim the run again; when the first
  execution ended, the worker stopped renewing the second one's lease. A step
  longer than the lease then restarted forever.

The lesson: the acceptance tests were written from the spec, and the spec did
not mention parallel branches. The simulator drives the Rust engine, not the
Python worker, so it could not see either bug.

**The review's other findings (2026-12-21)** were smaller: a foreign database
changed before it was refused, no limit on recoveries, a wrong step run before
its divergence was reported, dropped steps not detected, a worker that stopped
on one failed read, and polling that scanned every pending run. Each has a test
that failed before the fix; the reasons are in decisions D104 to D112.

**Known limit, now smaller.** Until 2026-12-21, two calls of the *same* step that
swapped places on replay got each other's results unnoticed. The engine now
compares a fingerprint of the arguments (D121). It still can't tell calls apart
whose arguments look alike: objects count only by their class.

**Changing code (G15, 2026-12-22).** Random runs are started with one version of
random workflow code and go through two changes of it, with failed attempts,
failed and retried runs and lost executions. No run may diverge, change an
answer, or call another step where one had already ended. The first design
failed: it assumed that history only grows, but retrying a failed run removes
the failed step, so an old run could have taken the new code and, say, paid with
the new service after the old one. Of eleven bugs planted one at a time, nine
were caught at once; two tests were extended until they caught the other two.

**Backups (2026-12-22).** Not a guarantee, but measured: an application and
Litestream 0.5.21 were killed at the same moment on Linux, 17 times, with a copy
in a local folder. The restored file was always sound and at most 2.3 seconds
behind. In the nine cases where this was compared run by run, only the newest
runs were missing. After four orderly stops nothing was missing. `scripts/check_litestream.py` repeats this.

**Schedules (G16, 2026-12-22).** The next planned time is compared with a search
that looks at the local clock in every single minute (150 random expressions
around clock changes in five zones), and with Python's own zone data (daily
times through two years, five zones). Random schedules with pauses, restarts and
two workers must start exactly the runs that simple arithmetic predicts. Three
processes whose clocks run ahead of one another, and a process killed again and
again, give every planned time one run. Of 21 bugs planted one at a time in the
calendar, the engine and both SDKs, 19 were caught at once, one of them by the
TypeScript compiler. A forgotten queue
needed another check in a test. The other bug changed nothing: it showed that a
part of the search was needless, and that part is gone. Not tested: power loss
while a schedule starts a run. It is one transaction, like every other write.

**Messages, children and queues (2026-12-22).** 37 tests of the public API. Eleven
bugs planted in the SDK one at a time are caught. At first three slipped through: one was no bug
as planted, and two were races that the tests didn't hit; those tests now force the timing.

**Parallel sleeps (2026-12-22).** Until then, and in 0.1.0, the first branch that
slept suspended the run before the others had stored their sleeps, so they ran
one after the other. No sleep was too short (G8), but two parallel hours took
two hours. While fixing it we found a possible lost wake-up in the new code for
messages, never released: a run could be parked while its main line was still
asking for a message. Both have tests that failed before the fix. Of twelve
bugs then planted in the engine and the SDK, eleven were caught at once; the twelfth, a
sleep one millisecond short after an early wake-up, needed a sharper test.

**Transaction steps (2026-12-22).** 27 tests of the API, among them a disk error
that the step's own code swallows. The kill test of the SDK has two transaction
steps, and compares their rows with the history after every kill. 12 bugs planted
in the SDK were caught.

**`sys.exit()` in workflow code (found 2026-12-22, also in 0.1.0).** It made the
worker run the workflow again without end, some 400 times a second, and in a
parallel branch it stopped all async runs of the worker. Now the run fails with
`SystemExit` (D169). Six tests, all of which failed before the fix.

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

**Upgrade from 0.1.0.** `test_upgrade.py` opens a database that the published
0.1.0 wrote, with runs that are finished, sleeping, waiting for a retry, in
parallel branches, and held by a process that died. All of them continue with
the right results. 0.1.0 refuses the upgraded file.

**Not covered yet:** power loss through the Python layer (the
power-loss test drives the Rust engine); lease loss to another
live worker mid-step is tested with a manual clock, not with two real
processes.
