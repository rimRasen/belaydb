# Progress

What to do next. Finished work moves to `progress/` (M0 to M5 and the 2026-12-21 review: [`progress/done-M0-M5.md`](progress/done-M0-M5.md); M6 onward: [`progress/done-M6.md`](progress/done-M6.md)). Decisions: index in [`DECISIONS.md`](DECISIONS.md). Milestones: PLAN §10.

## State
- **0.2.0 is published** (2026-12-23, tag `v0.2.0`, commit `135824b`): PyPI (7 wheels, sdist), crates.io (3 crates), GitHub release. 0.1.0 came out on 2026-12-21. npm has nothing yet.
- M0 to M12 are built, and transactional steps (G5). On `main` but not released: changing code (`patched`), schedules, `belaydb backup`, the correctness report, the agent and job watcher examples (schema v10 and v11). They would be 0.3.0.

## Next (in order)
The owner said on 2026-12-22: keep working through the milestones, and fix any bug on the way. Releases need their word.
1. **After the push of 2026-12-23:** CI must confirm macOS, and that `cargo deny` accepts `jiff` (Unlicense OR MIT). The first nightly run on this code should replace the older numbers in `docs/src/correctness.md`.
   **Launch posts** (PLAN §12): drafts are in `drafts/` (ignored by Git, only on this machine). The owner posts them, after using belaydb for a while with `job_watcher.py`.
2. On this machine TypeScript 7 fails under a path over 260 characters: copy `sdk/typescript` to a short path.
3. **M3 follow-ups:** torn-write faults; power cut during open.
4. **`belaydb doctor`** (assumption A1, D120): hints about disks that lie about fsync. Decide first what it can honestly claim.
5. **Small engine follow-up (D124):** name filter on `claim`.

## To investigate
- **The job watcher can't say "this run waits for your approval"**; it goes on watching. Found during the release of 0.2.0.
- **The job watcher restarts runs that a person cancelled** while their jobs were still waiting for a machine: they look like dropped ones (seen on 2026-12-23). GitHub's own drops come after about 15 minutes; that could tell them apart.
- **Long waits (D208), found with our own `job_watcher.py`:** a run that loops for days reads a long history on every resume. Wanted: going on in a fresh run, and a step that can say "not yet" without counting as an error.
- **macOS jobs on GitHub (measured 2026-12-22, 10:55 to 15:06 UTC):** Apple-chip Macs (`macos-15`, `macos-latest`) are scarce: 19 jobs dropped by GitHub, mostly after 15 minutes without a machine, 26 got one. Intel Macs (`macos-15-intel`): 11 of 11 ran. No macOS job that got a machine failed its tests. Ideas: build the Apple-chip wheel on an Intel Mac (cross-compile), so that one missing machine no longer blocks all Python package tests in `release.yml`; push less often while a release waits.
- Crash-loop throughput falls as restarts accumulate; check `Store::open` time and WAL size across restarts (ties to WAL checkpointing, PLAN §5.7).
- Group commit batches are about half the thread count (D63). Consider a bounded wait once latency targets exist.
- FULL commit cost on this machine varies 0.6-2 ms between runs (D63).

## Needs the owner
- Optional: GitHub Pages for the docs site; "require trusted publishing" for each crate on crates.io, so that a stolen token can't publish.
- The go-ahead for every further release.
- npm: account, environment `npm`, first version by hand (`RELEASING.md`, "npm").
- A formal trademark search for the name, if wanted. Only registries and the web were searched.
