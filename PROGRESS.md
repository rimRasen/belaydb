# Progress

What to do next. Finished work moves to `progress/` (M0 to M5 and the 2026-12-21 review: [`progress/done-M0-M5.md`](progress/done-M0-M5.md); M6 onward: [`progress/done-M6.md`](progress/done-M6.md)). Decisions: index in [`DECISIONS.md`](DECISIONS.md). Milestones: PLAN §10.

## State
- M0 to M10 are done, and transactional steps (G5). Everything since M8 is not released yet. **0.1.0 is published** (2026-12-21, tag `v0.1.0`, commit `61f44ad`): PyPI (7 wheels, sdist), crates.io (3 crates), GitHub release.
- Workspace: 162 Rust tests (plus 2 power-loss tests that run in CI) and 317 Python tests (the fork test runs on Linux and macOS only); a nightly workflow runs the randomized tests with many more cases; fmt and clippy `-D warnings` clean.

## Next (in order)
The owner said on 2026-12-22: fix the "busy" error, keep working through the milestones, and fix any other bug on the way. Releases still need their word.
0. **0.1.0 on PyPI can lose calls or damage the file when `sqlite3` opens it in the same process** (A7). Fixed on `main` for Linux, detected on macOS (D161). A release is the owner's decision; `main` also holds M8, so it would be 0.2.0, or a 0.1.1 with only this fix from a branch.
1. **M11, release 0.2.0** (the owner said yes on 2026-12-22). Version, changelog and texts are done; next: all checks, push, green dry run on that commit, then the tag `v0.2.0` on `e5d6dfc` (the owner agreed on 2026-12-22: push it once every check on that commit is green; trusted publishers on crates.io are saved), their approval on GitHub, test installs, and the docs that say "in 0.2.0" need no further change. Then the launch posts (PLAN §12); a draft about the second SQLite (D160) is in `drafts/` (ignored by Git, only on this machine), to be published after 0.2.0 is out. The agent example is done (`durable_agent.py`, `docs/src/agents.md`, D196) but **committed only locally**: push it after the release, because each push needs Macs that the release waits for.
   While GitHub lacks Macs, the owner wants work to go on (2026-12-22): **local commits only, no push** until `v0.2.0` is tagged and published. The tag goes on `e5d6dfc`, not on `HEAD`.
   **M12: versioning is built** (`patched`, G15, schema v10, D197 to D199, guide `docs/src/changing-code.md`), in local commits. Then **cron** (D200 to D202): done are `calendar.rs`, `engine/schedules.rs` (schema v11, `set_schedule`, `remove_schedule`, `schedules`, due runs started in `claim`), `belaydb schedules` and `unschedule`, with tests. **Left for cron:** upgrade test v10 to v11; Python `app.schedule(name, cron, workflow, *args, timezone="UTC", queue=None, max_delay=None, **kwargs)`, `app.unschedule(name) -> bool`, `app.schedules()` (refused in workflow code, times as `datetime` in UTC); TypeScript the same with `{ args, timezone, queue, maxDelayMs }`; tests in both, among them several processes at one planned time, a kill, and a comparison of next times with Python's `zoneinfo`; planted bugs; G16 in `spec/guarantees.md` (tests are named `g16_`); contract sections (Python 19, TypeScript 16), guide `docs/src/schedules.md` (say: removing the call doesn't remove the schedule; missed times give one run; zone data comes with the release; overlap is limited with a queue), `cli.md`, `storage-schema.md`, `comparison.md` ("no cron yet"), limits in section 11 and `python.md`, roadmap, changelog; `cargo deny` (not installed here, runs in CI) must accept `jiff` (Unlicense OR MIT). Next: the Litestream guide, then the correctness report v1.
2. On this machine TypeScript 7 fails under a path over 260 characters: copy `sdk/typescript` to a short path.
3. **M3 follow-ups:** torn-write faults; power cut during open.
4. **`belaydb doctor`** (assumption A1, D120): hints about disks that lie about fsync. Decide first what it can honestly claim.
5. **Small engine follow-up (D124):** name filter on `claim`.

## To investigate
- **macOS jobs on GitHub (measured 2026-12-22, 10:55 to 15:06 UTC):** Apple-chip Macs (`macos-15`, `macos-latest`) are scarce: 19 jobs dropped by GitHub, mostly after 15 minutes without a machine, 26 got one. Intel Macs (`macos-15-intel`): 11 of 11 ran. No macOS job that got a machine failed its tests. Ideas for after 0.2.0: build the Apple-chip wheel on an Intel Mac (cross-compile), so that one missing machine no longer blocks all Python package tests in `release.yml`; push less often while a release waits.
- Crash-loop throughput falls as restarts accumulate; check `Store::open` time and WAL size across restarts (ties to WAL checkpointing, PLAN §5.7).
- Group commit batches are about half the thread count (D63). Consider a bounded wait once latency targets exist.
- FULL commit cost on this machine varies 0.6-2 ms between runs (D63).

## Needs the owner
- Before the next release: a trusted publisher for each of the three crates on crates.io (`RELEASING.md`, "The first release", step 6), if not done yet. Optional: GitHub Pages for the docs site.
- The go-ahead for every further release.
- npm: account, environment `npm`, first version by hand (`RELEASING.md`, "npm").
- A formal trademark search for the name, if wanted. Only registries and the web were searched.
