# Decisions: simulator for M4 sleeps and retries (`crates/belaydb-sim`)

Made by the simulator agent on 2026-12-19, for the lead to merge into
DECISIONS.md. Numbered S1.. to avoid clashing with D-numbers.

**S1. The engine gets its own seeded stream: `with_rng(SplitMix64::from_seed(seed ^ ENGINE_RNG_STREAM))`.**
Retry deadlines now replay exactly from the seed (`same_seed_same_trace`
covers it: wake-up times are in the trace). Rejected: sharing the
simulator's generator with the engine (the engine draws one number per
scheduled retry, so any engine change in how many numbers it draws would
shift every later simulator choice and make old seeds meaningless).

**S2. Programs are generated per seed from a third stream (`seed ^ PROGRAM_STREAM`), once per simulation.**
1 to 5 steps; each step is a durable sleep (25%, one in five of length zero,
otherwise 1..40 s), a flaky step (30%: `max_attempts` 2..4, initial backoff
0.1..3.1 s, cap 4x, fails 30..70% of executions) or a plain step. The
program of a workflow never changes during a simulation, so replay calls the
same names in the same order (A5). Rejected: deriving programs from the
workflow number only, as before (every seed would test the same six
programs); drawing step kinds at execution time (would make replays
nondeterministic, i.e. test A5 violations instead of the engine).

**S3. Sleep steps call `Engine::sleep` directly, without `lookup_step` first.**
That is how an SDK will use it, and it exercises the engine's own replay
path (`StepAlreadyRecorded` -> `Elapsed`). The checker requires: first call
with d > 0 returns `Sleeping` with `wake_at == now + d` exactly; a replay
never suspends again (G3); a zero sleep records and returns `Elapsed`.

**S4. The G8 reference is one pending deadline per run, set by `Sleeping` / `RetryScheduled`, cleared at claim or cancel.**
Every claim of a run with a deadline asserts `wall clock >= deadline` (the
engine reads the same `ManualClock` inside the claim transaction, and the
simulator is single-threaded). After every random action and every drain
round, `next_wake_at()` must *equal* the earliest pending deadline of an
unfinished run (reported as G8 if later or missing, else as
"timer-reference"). Equality is stronger than the "never later" the task
asked for; it holds because the engine keeps exactly one timer per
suspended run and deletes it at claim, complete and cancel. If the engine
ever keeps extra timers on purpose, relax this to `<=`.

**S5. Backward wall-clock jumps: one time jump in four goes back up to 20 s (`ManualClock::set_wall_ms`).**
Monotonic time is untouched, as on a real machine. G8 must hold anyway
(deadlines are absolute wall-clock times compared at claim). The existing G6
reference (`attempt == latest attempt` for every successful write) still
holds; a backward jump can revive a lease that expired but was never
re-claimed, which is not a G6 violation (still only one owner).

**S6. "Zombie writes" use only leases the worker gave back (sleep, scheduled retry, completion).**
A zombie write (renew, release, complete, fail_step, sleep or record_step,
picked at random) must fail with `LeaseLost`. Leases lost to expiry are
deliberately excluded: after a backward clock jump such a lease can become
valid again while nobody else has claimed the run, which G6 allows. A
given-back lease is never valid again: the owner was cleared (or the run is
terminal), and any re-claim bumps the attempt.

**S7. Retry checks count only failures the engine accepted.**
Per (run, step) the reference keeps the number of `fail_step` calls that
returned `RetryScheduled`. Each new one must be exactly previous + 1 and
below `max_attempts`; `GaveUp.attempts` must equal `max_attempts` and come
right after `max_attempts - 1` accepted failures. The delay must be in
`[full/2, full]` where `full = min(initial * 2^(failures-1), cap)` (equal
jitter), and strictly in the future. Executions lost to a crash before the
failure was reported are G4 duplicates and not counted against the budget.
After `RetryScheduled` the step must have no checkpoint (`lookup_step`
returns `None` after resume, checked via the G3 reference both ways:
recorded <=> found).

**S8. G3 is checked byte for byte.**
The reference stores the exact outcome of every recorded step (result
payload, sleep marker with the deadline as decimal text and
`SLEEP_ENCODING`, or the `Err` payload of a step that gave up). Every
`lookup_step` hit and every final history entry must equal it; a lookup miss
for a recorded step is a lost checkpoint.

**S9. The drain waits like a worker: until `next_wake_at`, or a lease length when no timer is in the future.**
Round bound: `workflows * (2 * MAX_STEPS * MAX_ATTEMPTS + 4) + 20`, since
each round either claims or advances time, and a run suspends at most once
per sleep and `max_attempts - 1` times per flaky step. Flaky steps keep
failing during the drain; liveness still holds because each gives up after
`max_attempts`.

**S10. The faults-exercised assertions now also require** at least one
suspending sleep, one zero sleep, one scheduled retry, one give-up, one
claim after a deadline, one backward jump and one fenced zombie write
(D58 extended). Default stays 40 seeds (about 3.5 s debug, 1.4 s release).
Cancellation stays at about 2% of actions.

## Results

- 1,000 seeds (`SIM_SEEDS=1000`, release, 43 s): 467,189 engine calls,
  10,969 crashes, 5,289 duplicate effects, 5,411 fenced writes, 3,753
  completed, 2,247 cancelled, 2,691 suspending sleeps, 734 zero sleeps,
  2,822 scheduled retries, 542 give-ups, 5,128 claims after a deadline
  (G8 checked), 9,695 backward jumps, 8,490 fenced zombie writes. No
  violations.
- No engine bug found. No harness bug hit during development (the first run
  passed).
- Negative controls (temporary mutations of the checker, not committed):
  recording each deadline 1 ms late fails seed 1 with "timer-reference";
  treating a claim *at* the deadline as early fails seed 1 with G8 (so claims
  land exactly on deadlines and the boundary is tested); expecting `Ok` for a
  given-up step fails seed 1 with G3.
