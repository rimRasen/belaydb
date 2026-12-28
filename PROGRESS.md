# Progress

What to do next. Finished work moves to `progress/` (M0 to M5 and the 2026-12-21 review: [`progress/done-M0-M5.md`](progress/done-M0-M5.md); M6 onward: [`progress/done-M6.md`](progress/done-M6.md)). Decisions: index in [`DECISIONS.md`](DECISIONS.md). Milestones: PLAN §10.

## State
- **0.2.0 is published** (2026-12-23, tag `v0.2.0`, commit `135824b`): PyPI (7 wheels, sdist), crates.io (3 crates), GitHub release. 0.1.0 came out on 2026-12-21. npm has nothing yet.
- **0.3.0 is being released** (owner's word, 2026-12-24): M12 and `continue_as_new` (schema v10 to v12). Order: green checks, dry run and nightly on the release commit, then tag `v0.3.0` on it, the owner's approval on GitHub, install check. Upgrades are tested from files that 0.1.0 and 0.2.0 wrote (`test_upgrade.py`, `test_upgrade_v0_2_0.py`).

- **After 0.3.0:** steps that say "not yet" (D217, G18, schema v13), Python and TypeScript. The pull request must not be merged before `v0.3.0` is tagged: it changes the schema. The release that contains it needs an upgrade test with a file written by 0.3.0 (D212), and 0.3.0 is the last version for which the old `job_watcher.py` is right.

## Next (in order)
The owner said on 2026-12-22: keep working through the milestones, and fix any bug on the way. Releases need their word.
1. **Launch posts** (PLAN §12): drafts are in `drafts/` (ignored by Git, only on this machine). The owner posts them, after using belaydb for a while with `job_watcher.py`.
2. On this machine TypeScript 7 fails under a path over 260 characters: copy `sdk/typescript` to a short path.
3. **M3 follow-ups:** torn-write faults; power cut during open.
4. **`belaydb doctor`** (assumption A1, D120): hints about disks that lie about fsync. Decide first what it can honestly claim.
5. **Small engine follow-up (D124):** name filter on `claim`.

## To investigate
- **"disk I/O error", once (2026-12-24, Windows, under load):** the test of G17 with kills got it when it opened the file with Python's own `sqlite3` (3.50.4) after all belaydb processes had ended. Not reproduced in 18 repetitions and 609 other databases with 1,218 kills, all of them intact. The cause is unknown; a virus scanner that holds the log for a moment would fit. If it comes back, print `sqlite_errorname`.
- **Long waits (D208), found with our own `job_watcher.py`:** a run that loops for days reads a long history on every resume. `continue_as_new` (D211) solves that, and a step can say "not yet" (D217, on a branch until 0.3.0 is out).
- **macOS jobs on GitHub (measured 2026-12-22, 10:55 to 15:06 UTC):** Apple-chip Macs (`macos-15`, `macos-latest`) are scarce: 19 jobs dropped by GitHub, mostly after 15 minutes without a machine, 26 got one. Intel Macs (`macos-15-intel`): 11 of 11 ran. No macOS job that got a machine failed its tests. Since D210 only tests need an Apple chip, no build. Left to do: push less often while a release waits.
- Crash-loop throughput falls as restarts accumulate; check `Store::open` time and WAL size across restarts (ties to WAL checkpointing, PLAN §5.7).
- Group commit batches are about half the thread count (D63). Consider a bounded wait once latency targets exist.
- FULL commit cost on this machine varies 0.6-2 ms between runs (D63).

## Needs the owner
- Optional: GitHub Pages for the docs site; "require trusted publishing" for each crate on crates.io, so that a stolen token can't publish.
- The go-ahead for every further release.
- npm: account, environment `npm`, first version by hand (`RELEASING.md`, "npm").
- A formal trademark search for the name, if wanted. Only registries and the web were searched.
