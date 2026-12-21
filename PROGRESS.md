# Progress

What to do next. Finished work moves to `progress/` (M0 to M5: [`progress/done-M0-M5.md`](progress/done-M0-M5.md)). Decisions: index in [`DECISIONS.md`](DECISIONS.md). Milestones: PLAN §10.

## State
- M0 to M5 are done: storage, engine, simulator, power-loss tests, timers and retries, Python SDK. Nothing is published to PyPI or crates.io.
- Workspace: 62 Rust tests (plus 2 power-loss tests that run in CI) and 173 Python tests; fmt and clippy `-D warnings` clean.

## Next (in order)
0. **Other findings of the 2026-12-21 review, not fixed yet:**
   - Opening another application's database switches it to WAL before refusing it (`open_writer` runs before `migrate`).
   - A step that kills the process never uses up its retry budget; there is no limit on recovery attempts.
   - A `StorageError` from `next_wake_at` stops the worker.
   - After a code change, a step waiting for a retry runs the new step's body before the divergence is reported.
   - A replay that calls fewer steps than recorded is not detected.
   - A worker with no free slot polls every 5 ms while any timer is due.
   - `claim` and `next_wake_at` scan all pending runs (about 50 ms each at 100,000 sleeping runs).
   - Planned but missing: fork detection (PLAN §5.7), the 2 MB payload limit that `docs/src/architecture.md` describes, WAL size control, nightly simulator runs, fuzzing.
   - G3 says "never executed again", which is too strong for a stalled worker; the power-loss test exercises the storage layer, not `record_step`.
   - D94: a bad deploy permanently fails in-flight runs, with no way to retry them yet.
1. **M6 Operator CLI** (list, inspect, cancel, retry failed) — the last milestone before v0.1.
2. **M7 v0.1 release**: README quickstart, comparison page review, correctness report pass, publish to crates.io and PyPI (needs owner decisions: accounts, final version number).
3. **Small engine follow-ups from M5 (D99):** attempt count in `lookup_step`/`history`, `Engine.close()`, name filter on `claim`.
4. **M3 follow-ups:** torn-write faults; power cut during open; fsync the parent directory on file creation.
5. **Python crash test coverage:** only ~1.5 kills per run because the workflow finishes fast; lengthen the workflow so each run sees more kills.

## To investigate
- Crash-loop throughput falls as restarts accumulate; check `Store::open` time and WAL size across restarts (ties to WAL checkpointing, PLAN §5.7).
- Group commit batches are about half the thread count (D63). Consider a bounded wait once latency targets exist.
- FULL commit cost on this machine varies 0.6-2 ms between runs (D63).

## Needs the owner
- Nothing pending.

## Open questions
- G5 (exactly-once transactional steps) in v0.1 or v0.2.
