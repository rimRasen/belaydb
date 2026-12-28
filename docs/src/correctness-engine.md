# Evidence: the engine

Simulators, reference models and random programs, with numbers. [Back to the report](correctness.md).

## Engine logic under crashes, clock jumps and cancellation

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

## Model-based test of the engine API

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

**Nightly.** A scheduled workflow (`nightly.yml`) runs the simulator, the model
test, the damaged-file test, the crash loop, and the random programs for changed
code and schedules (below) with many more cases, on seeds that change every night.

**Starting a run twice (G2, 2026-12-22).** Four engines, each with its own
connection to one file, start the same 100 IDs at the same moment. Each time
exactly one is told that it started the run, and its input is the stored one. A
planted bug that tells every caller "started" is caught.

**Not covered yet (both sections above):** power loss inside the simulator
(planned: a fault-injecting SQLite file layer),
wake-up latency after a deadline (depends on the SDK's polling, M5).

## Later features

**Changing code (G15, 2026-12-22).** Random runs are started with one version of
random workflow code and go through two changes of it, with failed attempts,
failed and retried runs and lost executions. No run may diverge, change an
answer, or call another step where one had already ended. The first design
failed: it assumed that history only grows, but retrying a failed run removes
the failed step, so an old run could have taken the new code and, say, paid with
the new service after the old one. Of eleven bugs planted one at a time, nine
were caught at once; two tests were extended until they caught the other two.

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

**Fresh rounds (G17, 2026-12-24).** In the second simulator runs go through one to
three rounds, and workers that lost their lease try to end a round as well. In the
kill test, runs of four rounds add a row to a table in each: 300 kills on Windows,
2,517 new rounds, none lost, skipped or repeated. The power-loss test on Linux does
the same. Of 17 bugs planted one at a time in the engine and the Python SDK, 15
were noticed at once, three of them only because a test never ended; those tests
now fail instead. One needed a new test: a wait that its code gave up stayed behind
for the next round. One changed nothing, because a second check covers it. The bug
that matters most, a switch in two transactions, was caught only by killing
processes. The first nightly run found a wrong prediction in the simulator itself, for a
worker that asks for a step while its run is already in a later round: the engine
refuses, and now the simulator demands it.

**Not yet (G18, 2026-12-28).** In the second simulator, steps say "not yet", with and
without a time limit, fail in between, lose their worker and are looked up too early;
the reference predicts every answer. 300 programs showed no disagreement. Of 13 bugs
planted one at a time in the engine, the scenario tests caught all 13, the
simulator, with 40 programs each, 6. What it doesn't see are mostly rows that are
left with something they shouldn't have, which only a rare later call would notice.
Python workers whose steps say "not yet" are killed again and again: no look comes
early. Not tested: power loss of its own. It is one transaction, like every other
write.
