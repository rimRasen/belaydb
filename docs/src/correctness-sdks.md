# Evidence: the Python SDK

Tests of the public API and of real worker processes, with numbers. [Back to the report](correctness.md).

## Python SDK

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

**Kills during sleeps (G8, 2026-12-22).** Workers are killed while 30 runs sleep, half
of them in `async` workflows, which store a sleep in another way. After every
kill the stored wake-up times are compared with those seen before: they must not
move, and no run may go on before its time. In nine runs all 30 runs were asleep
at one of the 2 to 4 kills, and all finished. Three planted bugs (a sleep too
short, a sleep that starts over, a run woken halfway) are caught.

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

**Upgrade from 0.1.0.** `test_upgrade.py` opens a database that the published
0.1.0 wrote, with runs that are finished, sleeping, waiting for a retry, in
parallel branches, and held by a process that died. All of them continue with
the right results. 0.1.0 refuses the upgraded file.

**Steps that say "not yet" (2026-12-28).** Of 13 bugs planted in the Python SDK and 8
in the TypeScript SDK, one at a time, four got past the first tests: a trace that
called "not yet" an error, a run that stayed in memory, one that was suspended a
second late, and a step in a branch that asked about the wrong place and so came
early. Now there are tests for all four.

**Not covered yet:** power loss through the Python layer (the
power-loss test drives the Rust engine); lease loss to another
live worker mid-step is tested with a manual clock, not with two real
processes.
