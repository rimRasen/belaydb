# Model-based test, M4 extension (MM1-MM9)

Extends the reference model of D43 (`crates/belaydb-core/tests/engine.rs`, `mod model`) to durable sleep, retries with backoff, timers, `next_wake_at` and wall-clock jumps (G8, with G3/G6/G7/G10 re-checked on the new paths).

**MM1. New operations: `Sleep`, `Fail`, `NextWake`, `WallBack`; `Advance` kept.** Sleep durations are 0 with weight 1 and 1..30 000 ms with weight 3, so zero-length sleeps (record, keep lease) and real suspensions both occur; `Advance` (0..40 s) crosses most deadlines within one or two ops. `WallBack` sets the wall clock 0..60 s back with `ManualClock::set_wall_ms`, because G8 is defined on wall-clock time and the engine persists wall-clock deadlines and lease expiries. Rejected: forward `set_wall_ms` jumps (indistinguishable from `Advance` for the engine, which reads only wall time).

**MM2. Five fixed retry policies, not random ones.** `max_attempts` 1 (no retry), 2 with zero backoff (timer due immediately: exercises the `wake_at <= now` claim boundary), 3 with 1 s..4 s, 4 with 5 s..12 s (hits the cap), and one invalid policy (`max_attempts` 0). Fixed policies keep failing cases readable and make the boundaries (zero delay, cap) certain to appear; different policies on successive failures of the same step are allowed, as in the engine (the policy is not stored). Rejected: arbitrary generated policies, which mostly produce delays that `Advance` never crosses.

**MM3. Random delays: accept-in-bounds, then adopt the engine's deadline.** The engine's jitter is random, so the model cannot predict `wake_at_ms`. The model computes the equal-jitter bounds `[full/2, full]`, with `full = min(max_backoff, initial * 2^(failures-1))`, written independently of the crate-private `RetryPolicy::delay_ms`; the harness asserts the engine's deadline lies within them, and then stores that exact deadline as the model's timer, so later claim filtering and `next_wake_at` comparisons are exact. Sleep deadlines are deterministic (`now + d`) and are compared exactly. Rejected: copying `delay_ms` into the test (would test the formula against itself).

**MM4. The engine is seeded per case.** A proptest-generated `seed: u64` feeds `Engine::with_rng(SplitMix64::from_seed(seed))`, so a failing case (printed by proptest with its seed) replays with the same delays and shrinks deterministically.

**MM5. One timer per run in the model (`Option<u64>`).** The engine keys timers by (run, step index), but a run can only be suspended while it holds the lease, suspending gives the lease back, and the next claim deletes all its timers; so at most one exists. The stored-state check reads the `timers` table directly and compares it with the model, so a second timer would be caught rather than assumed away.

**MM6. Failure counts are per (run, step index) with the step name.** That is what divergence needs: a pending failure under another name is a divergence for `record_step`, `sleep` and `fail_step` alike. A sleep or a success at a failed step's index (same name) records the checkpoint and clears the count, as the engine does. `lookup_step` sees checkpoints only, never pending failures.

**MM7. Stronger stored-state comparison after every operation.** Besides status/attempt/lease owner (D43) the harness now compares lease expiry, `next_wake_at()` against the model's earliest pending timer, the full history (index, name and kind: ok / err / sleep-with-deadline, parsed from the `SLEEP_ENCODING` payload), and, by SQL, step `attempts`, the `step_failures` rows and the `timers` rows. History equality replaces the length check of D43 and subsumes it. Rejected: checking only history lengths, as briefed: lengths would miss a sleep recorded with the wrong deadline or a give-up recorded as `ok`.

**MM8. `NextWake` is also an explicit operation** although it is checked after every operation anyway, so it shows up as an op in shrunk failing cases.

**MM9. Default size unchanged** (64 cases of up to 80 ops); run locally with `PROPTEST_CASES=2000` before committing. Mutation-checked: six deliberate model bugs (claim waking a timer one ms late, claim not clearing timers, retry not giving the lease back, complete/cancel not clearing timers, success not counting earlier failures in `attempts`, failure-name divergence check disabled) were each caught at 500 cases.

## Findings

No disagreement between the engine and the model at 64 or 2,000 cases. No engine bug found.
