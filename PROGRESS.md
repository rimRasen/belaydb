# Progress

What to do next. Finished work moves to `progress/` (M0 to M5 and the 2026-12-21 review: [`progress/done-M0-M5.md`](progress/done-M0-M5.md); M6 onward: [`progress/done-M6.md`](progress/done-M6.md)). Decisions: index in [`DECISIONS.md`](DECISIONS.md). Milestones: PLAN §10.

## State
- M0 to M6 are done, and M7 (v0.1 release) is prepared: everything except the publishing itself. Nothing is on PyPI or crates.io yet.
- Workspace: 90 Rust tests (plus 2 power-loss tests that run in CI) and 209 Python tests (the fork test runs on Linux and macOS only); a nightly workflow runs the randomized tests with many more cases; fmt and clippy `-D warnings` clean.

## Next (in order)
1. **Publish v0.1.0** with the owner, following `RELEASING.md`: one-time setup, crates by hand, tag. The changelog is dated 2026-12-21; a later release needs a new date and a new dry run. Afterwards change "Prepared, not published yet" in `docs/src/introduction.md` and `docs/src/roadmap.md`.
2. **M8** (messages, queues, child workflows; PLAN §10) and G5, transactional steps (D127).
3. **M3 follow-ups:** torn-write faults; power cut during open.
4. **`belaydb doctor`** (assumption A1, D120): hints about disks that lie about fsync. Decide first what it can honestly claim.
5. **Small engine follow-ups (D124):** `Engine.close()`, name filter on `claim`.

## To investigate
- Crash-loop throughput falls as restarts accumulate; check `Store::open` time and WAL size across restarts (ties to WAL checkpointing, PLAN §5.7).
- Group commit batches are about half the thread count (D63). Consider a bounded wait once latency targets exist.
- FULL commit cost on this machine varies 0.6-2 ms between runs (D63).

## Needs the owner
- The one-time setup in `RELEASING.md`: two GitHub environments, a PyPI account with a pending publisher, a crates.io login; optionally GitHub Pages.
- The go-ahead for the release itself. The version number 0.1.0 is confirmed (2026-12-21).
- A formal trademark search for the name, if wanted. Only registries and the web were searched.
