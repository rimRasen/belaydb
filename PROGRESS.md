# Progress

## Current milestone: M0 — Foundations (see PLAN.md §10)

### Done
- 2026-12-19: Cargo workspace with `engine-core`, `engine-storage`, `engine-sim`, `engine-cli`; SDK placeholders.
- 2026-12-19: `Clock` (system + manual, wall vs monotonic) and `RandomSource` (SplitMix64) in `engine-core`, with tests.
- 2026-12-19: `SimEnv` seed-driven environment in `engine-sim`, with a reproducibility test.
- 2026-12-19: Lint rules (`clippy.toml` bans direct clock/sleep calls), rustfmt, cargo-deny config.
- 2026-12-19: CI workflow: fmt, clippy, tests on Linux/macOS/Windows plus MSRV 1.85, cargo-deny.
- 2026-12-19: Dual MIT/Apache-2.0 licences, CLAUDE.md, guarantees spec draft v0.

### Remaining for M0
- [x] MSVC build tools installed; `cargo test --workspace` passes locally (8 tests), plus fmt and clippy `-D warnings`. Verified the `clippy.toml` ban fires on a direct `Instant::now` call.
- Note (Windows dev): run cargo from PowerShell, not Git Bash; Git Bash's own `link` shadows the MSVC linker.
- [x] `git init` (branch `main`).
- [ ] First commit, push to a GitHub repo, and confirm CI is green on all three OSes.
- [ ] Pick the project name (PLAN.md §13), then rename `engine-*` crates and the licence holder line.

### Next milestone: M1 — Storage layer
First task: add `rusqlite` (bundled) to `engine-storage`; open a connection with the pragmas from PLAN.md §5.3 and a test that reads them back.

## Open questions
- Project name.
- Async model confirmation (PLAN.md §5.6) — due at M2.
