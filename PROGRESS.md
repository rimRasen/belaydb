# Progress

Decisions are logged in `DECISIONS.md`. Milestones are in `PLAN.md` §10.

## M0 — Foundations: done (2026-12-19), except items needing the owner
- Workspace, `Clock`/`RandomSource`, `SimEnv`, lint rules, CI, licences, CLAUDE.md, guarantees spec v0.
- Open: push to a GitHub repo and confirm CI on 3 OSes (needs the repo to exist); pick the project name.

## M1 — Storage layer: done (2026-12-19)
- `engine-storage`: `Store::open` (location refusal, owner-only file, pragmas, WAL, ownership + forward-only migrations), schema v1, single writer thread with group commit and per-operation savepoints, pooled snapshot readers, `WriterStats`.
- 16 storage tests including a concurrent property test. Whole workspace: 24 tests, clippy `-D warnings` clean.
- Deferred: WAL size monitoring and periodic checkpoints (PLAN §5.7) → M10. Real crash/power-loss tests → M3.

## Now: M2 — Core state machine (lead) + parallel agents
- Lead: `engine-core` workflow/step/lease/recovery API over `engine-storage`.
- Agents (separate worktrees, disjoint files): crash-loop harness, Python SDK packaging scaffold, docs site + repo hygiene, storage benchmarks.

## Open questions
- Project name.
- G6 lease rule under backward clock jumps; G8 handling of long-overdue timers; G5 in v0.1 or v0.2.
