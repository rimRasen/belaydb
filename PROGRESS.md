# Progress

Decisions are logged in `DECISIONS.md` (agents' full entries in `decisions/`). Milestones are in `PLAN.md` §10.

## Done
- **M0 Foundations** (2026-12-19). Open items need the owner: create a GitHub repo and push, confirm CI on 3 OSes; pick the project name.
- **M1 Storage layer** (2026-12-19). Writer thread with group commit, savepoints, migrations, refusals.
- **M2 Core state machine** (2026-12-19). `Engine`: start, claim with fencing, renew/release, lookup/record step with divergence detection, complete, cancel, get/list/history. Model-based property test against a reference model.
- **Parallel agent work merged** (2026-12-19):
  - `engine-crashtest`: real-process kill loop; every acknowledged write survived in all runs (up to 200 kills, ~22k ids per run).
  - Docs: mdBook site in `docs/` (concepts glossary, guarantees, architecture, storage, comparison, roadmap), CONTRIBUTING, SECURITY, CODE_OF_CONDUCT, issue/PR templates, docs CI.
  - Python packaging scaffold: `sdk/python` builds a wheel with maturin; pytest passes locally (4 tests).
- Workspace: 40 Rust tests + 4 Python tests, clippy `-D warnings` clean.

## Next
1. **M3 Simulator + fault injection** (critical path): seeded simulator driving `Engine` with simulated workers that crash at random points; history checker for G2-G10; fault-injecting SQLite file layer for power-loss tests (needs a written justification for `unsafe`, or LazyFS on Linux CI).
2. **M4 Timers and retries** (durable sleep API, backoff with jitter, per-step timeouts).

## To investigate
- Crash-test agent saw per-run throughput fall as restarts accumulate (200 runs acknowledged no more ids than 50). Check `Store::open` time and WAL size across restarts. Possibly Windows fsync cost; possibly WAL growth (ties to deferred WAL checkpoint work, PLAN §5.7).
- None of the three GitHub workflows (`ci.yml`, `python.yml`, `docs.yml`) has ever run: there is no remote yet. `cargo deny check` has not been run locally.

## Needs the owner
- Project name (also replaces the PyPI name `engine`, which is very likely taken).
- GitHub repository to push to.
- Contact email for `CODE_OF_CONDUCT.md`.

## Open questions
- G8: handling of long-overdue timers after an outage. G5 in v0.1 or v0.2.
