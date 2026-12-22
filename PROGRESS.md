# Progress

What to do next. Finished work moves to `progress/` (M0 to M5 and the 2026-12-21 review: [`progress/done-M0-M5.md`](progress/done-M0-M5.md); M6 onward: [`progress/done-M6.md`](progress/done-M6.md)). Decisions: index in [`DECISIONS.md`](DECISIONS.md). Milestones: PLAN §10.

## State
- M0 to M8 are done, and transactional steps (G5). M8 (messages, child workflows, queues) and G5 are not released yet. **0.1.0 is published** (2026-12-21, tag `v0.1.0`, commit `61f44ad`): PyPI (7 wheels, sdist), crates.io (3 crates), GitHub release.
- Workspace: 144 Rust tests (plus 2 power-loss tests that run in CI) and 292 Python tests (the fork test runs on Linux and macOS only); a nightly workflow runs the randomized tests with many more cases; fmt and clippy `-D warnings` clean.

## Next (in order)
The owner said on 2026-12-22: fix the "busy" error, keep working through the milestones, and fix any other bug on the way. Releases still need their word.
0. **0.1.0 on PyPI can lose calls or damage the file when `sqlite3` opens it in the same process** (A7). Fixed on `main` for Linux, detected on macOS (D161). A release is the owner's decision; `main` also holds M8, so it would be 0.2.0, or a 0.1.1 with only this fix from a branch.
1. **M9, TypeScript SDK** (in progress): design in D170 to D185. **State:** `native/` is complete and compiles (build in `sdk/typescript`: `npm install --ignore-scripts`, `npm run build:debug`). `src/` is written completely; 28 tests in `test/` pass on Windows, with a kill test (100 kills: 375 steps repeated, nothing lost). On this machine TypeScript 7 fails under a path over 260 characters: copy `sdk/typescript` to a short path. Next: a test that pins fingerprints; planted bugs; `API.md`; CI for 3 OSes (`BELAYDB_KILLS`, Node 22.13 needs `--experimental-strip-types`; search for `unsafe` in `native/src`, D178; `cargo deny` with the new crates); release workflow; README; docs page. Order: crate `sdk/typescript/native` (`belaydb-node`, napi 3: thread pool, lease keeper, all engine calls that `sdk/python/src/lib.rs` has) → contract `sdk/typescript/API.md` → `src/*.ts` (App, steps, `parallel`, sleep, recv/send, children, queues, transactions, worker) → `node:test` tests, a kill test, planted bugs → CI for 3 OSes, `release.yml`, docs page `docs/src/typescript.md`. Publishing to npm needs the owner (account, trusted publisher). Then M10 (OpenTelemetry, retention; "no network calls" limits what telemetry can mean).
2. **M3 follow-ups:** torn-write faults; power cut during open.
3. **`belaydb doctor`** (assumption A1, D120): hints about disks that lie about fsync. Decide first what it can honestly claim.
4. **Small engine follow-ups (D124):** `Engine.close()`, name filter on `claim`.

## To investigate
- Crash-loop throughput falls as restarts accumulate; check `Store::open` time and WAL size across restarts (ties to WAL checkpointing, PLAN §5.7).
- Group commit batches are about half the thread count (D63). Consider a bounded wait once latency targets exist.
- FULL commit cost on this machine varies 0.6-2 ms between runs (D63).

## Needs the owner
- Before the next release: a trusted publisher for each of the three crates on crates.io (`RELEASING.md`, "The first release", step 6), if not done yet. Optional: GitHub Pages for the docs site.
- The go-ahead for every further release.
- A formal trademark search for the name, if wanted. Only registries and the web were searched.
