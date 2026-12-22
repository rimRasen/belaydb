# Progress

What to do next. Finished work moves to `progress/` (M0 to M5 and the 2026-12-21 review: [`progress/done-M0-M5.md`](progress/done-M0-M5.md); M6 onward: [`progress/done-M6.md`](progress/done-M6.md)). Decisions: index in [`DECISIONS.md`](DECISIONS.md). Milestones: PLAN §10.

## State
- M0 to M8 are done, and transactional steps (G5). M8 (messages, child workflows, queues) and G5 are not released yet. **0.1.0 is published** (2026-12-21, tag `v0.1.0`, commit `61f44ad`): PyPI (7 wheels, sdist), crates.io (3 crates), GitHub release.
- Workspace: 153 Rust tests (plus 2 power-loss tests that run in CI) and 299 Python tests (the fork test runs on Linux and macOS only); a nightly workflow runs the randomized tests with many more cases; fmt and clippy `-D warnings` clean.

## Next (in order)
The owner said on 2026-12-22: fix the "busy" error, keep working through the milestones, and fix any other bug on the way. Releases still need their word.
0. **0.1.0 on PyPI can lose calls or damage the file when `sqlite3` opens it in the same process** (A7). Fixed on `main` for Linux, detected on macOS (D161). A release is the owner's decision; `main` also holds M8, so it would be 0.2.0, or a 0.1.1 with only this fix from a branch.
1. **M9, TypeScript SDK**: built, documented (`docs/src/typescript.md`), in CI. Open: a green dry run of `release.yml` with the npm jobs (D186; the glibc build failed once, fixed in `9e6a1dc`, check its dry run) and macOS. Publishing to npm needs the owner (`RELEASING.md`, "npm"). On this machine TypeScript 7 fails under a path over 260 characters: copy `sdk/typescript` to a short path.
2. **M10, retention and telemetry** (in progress). Retention is written, tested and documented (D187 to D192, G14, `docs/src/retention.md`): engine, simulator, `belaydb prune`, both SDKs. `App.close()` in Python now closes the file (D193). Next: telemetry as designed in D194 and D195 (nothing written yet): Python `telemetry=True` (hooks: `_worker._run_sync/_run_async`, `_runtime.call_sync_step`, `_try_transaction`, `_execute_async_step`), TypeScript `telemetry: otel` (hooks: `worker.ts` `#execute`, `steps.ts`), tests with the OpenTelemetry SDK's in-memory exporters, contracts (Python section 17, TypeScript 14), a docs page, CHANGELOG.
3. **M3 follow-ups:** torn-write faults; power cut during open.
4. **`belaydb doctor`** (assumption A1, D120): hints about disks that lie about fsync. Decide first what it can honestly claim.
5. **Small engine follow-up (D124):** name filter on `claim`.

## To investigate
- Crash-loop throughput falls as restarts accumulate; check `Store::open` time and WAL size across restarts (ties to WAL checkpointing, PLAN §5.7).
- Group commit batches are about half the thread count (D63). Consider a bounded wait once latency targets exist.
- FULL commit cost on this machine varies 0.6-2 ms between runs (D63).

## Needs the owner
- Before the next release: a trusted publisher for each of the three crates on crates.io (`RELEASING.md`, "The first release", step 6), if not done yet. Optional: GitHub Pages for the docs site.
- The go-ahead for every further release.
- npm: account, environment `npm`, first version by hand (`RELEASING.md`, "npm").
- A formal trademark search for the name, if wanted. Only registries and the web were searched.
