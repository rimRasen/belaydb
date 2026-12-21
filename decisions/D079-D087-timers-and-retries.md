# Decisions: Timers and retries (M4)

Index and rules: [`DECISIONS.md`](../DECISIONS.md).

## Timers and retries, M4 (2026-12-19)

**D79. A sleep and a retry delay are both a "suspension": a timer row plus giving the lease back.** `claim` already skipped runs with a future timer (D44); now it also deletes the timers of the runs it hands out. Waking up = becoming claimable, so G8 needs no separate timer machinery and holds whatever happens to the worker that set the deadline. Rejected: the worker keeping its lease and waiting in memory (lost on crash; holds a lease for hours); a separate wake-up scheduler (a second code path that could fire early).

**D80. A sleep is recorded as the step's checkpoint immediately,** with the deadline as its payload (encoding `belaydb.sleep`). The run can't be claimed before the deadline, so by the time a replay reaches the sleep it is over and the call returns `Elapsed`. Zero-length sleeps record the step and don't suspend. Rejected: recording the checkpoint only after waking (needs a wake-up write and a clock comparison in the SDK).

**D81. Retry budgets are durable (`step_failures`, schema v2).** A crash must not reset the count, or a crash loop could retry a step forever. Rows exist only between the first failure and the final outcome. When the budget is spent, the error becomes the step's recorded outcome (`Outcome::Err`) and the workflow continues with it; workflow code decides what a failed step means. Successful steps record how many executions they took (`steps.attempts`).

**D82. Backoff is exponential with "equal jitter":** delay in [full/2, full] where full = min(max_backoff, initial × 2^(failures−1)). Half fixed so a retry is never immediate; half random so many failing runs spread out. Rejected: "full jitter" [0, full] (can retry immediately), no jitter (thundering herd). Jitter comes from the engine's `RandomSource` (`Engine::with_rng`), so simulator seeds fix every delay.

**D83. Long-overdue deadlines (open question from the spec) fire as soon as a worker claims them, with no special rate limit.** `claim`'s `limit` already bounds how many runs a worker takes at once, and claim order stays oldest-created first. Revisit if a real outage shows a burst problem.

**D84. Per-step timeouts are the SDK's job, not the core's.** The core never runs user code (D7), so it can't interrupt it. The SDK enforces a timeout (async cancellation) and reports it through `fail_step` like any other failure, so it counts against the retry budget. Long steps must renew their lease. This moves the "per-step timeouts" item of M4 into M5.

**D85. G8 reworded** to what the engine can promise: never handed out before the deadline (wall clock at claim time), never lost; wake latency after the deadline depends on how often workers poll, which `next_wake_at` makes efficient and the SDK will document.

**D86. M4 testing split across two agents (you allowed sub-agents).** The core API (schema v2, `sleep`, `fail_step`, `next_wake_at`) was built and committed first by the lead, because both test extensions depend on it. Then two agents worked in parallel in separate worktrees on disjoint files: the seeded simulator (`decisions/agent-S-simulator-m4.md`, S1-S10) and the model-based test (`decisions/agent-MM-model-test-m4.md`, MM1-MM9). Both found no engine bugs. Because "no failures" could mean "checks not wired in", each agent also planted deliberate bugs in its own checker (3 in the simulator, 6 in the model), and every one was caught. The lead re-ran 1,000 seeds the agent had not used (5001-6000): no violations.

**D87. Simulator now checks `next_wake_at()` for exact equality** with the earliest pending deadline (stricter than "never later"), and fences "zombie writes": writes with a lease the worker gave back on sleep, retry or completion must fail. Leases lost to expiry are excluded from that check on purpose: after a backward clock jump an expired, un-reclaimed lease can become valid again, which G6 allows.
