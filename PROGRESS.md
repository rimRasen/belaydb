# Progress

What to do next. Finished work moves to `progress/` (M0 to M5 and the 2026-12-21 review: [`progress/done-M0-M5.md`](progress/done-M0-M5.md)). Decisions: index in [`DECISIONS.md`](DECISIONS.md). Milestones: PLAN §10.

## State
- M0 to M5 are done: storage, engine, simulator, power-loss tests, timers and retries, Python SDK. All findings of the 2026-12-21 review are fixed. Nothing is published to PyPI or crates.io.
- Workspace: 76 Rust tests (plus 2 power-loss tests that run in CI) and 186 Python tests (the fork test runs on Linux and macOS only); a nightly workflow runs the randomized tests with many more cases; fmt and clippy `-D warnings` clean.

## Next (in order)
1. **M6 Operator CLI** (list, inspect, cancel, retry failed) — the last milestone before v0.1. `Engine::retry_failed` exists (D108).
2. **M7 v0.1 release**: README quickstart, comparison page review, correctness report pass, publish to crates.io and PyPI (needs owner decisions: accounts, final version number).
3. **Small engine follow-ups from M5 (D99):** attempt count in `lookup_step`/`history`, `Engine.close()`, name filter on `claim`.
4. **M3 follow-ups:** torn-write faults; power cut during open; fsync the parent directory on file creation.
5. **Fingerprint of step arguments** (D102), to catch same-named steps that swap places. Decide before v0.1, since it changes the database format.
6. **Python crash test coverage:** only ~1.5 kills per run because the workflow finishes fast; lengthen the workflow so each run sees more kills.

## To investigate
- Crash-loop throughput falls as restarts accumulate; check `Store::open` time and WAL size across restarts (ties to WAL checkpointing, PLAN §5.7).
- Group commit batches are about half the thread count (D63). Consider a bounded wait once latency targets exist.
- FULL commit cost on this machine varies 0.6-2 ms between runs (D63).

## Needs the owner
- Nothing pending.

## Open questions
- G5 (exactly-once transactional steps) in v0.1 or v0.2.
