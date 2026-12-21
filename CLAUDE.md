# CLAUDE.md

Rigor-first durable execution engine on SQLite: Rust core, Python then TypeScript bindings.
Current state and next task: `PROGRESS.md`. Promises we make: `spec/guarantees.md`.

## Finding documents (read only what you need)
These root files are short indexes; the text is in the folder next to them, split by topic, with number ranges in the file names.
- `DECISIONS.md` → `decisions/D<first>-D<last>-<topic>.md`. For one entry: `grep -n "D36\." decisions/*.md`.
- `PLAN.md` → `plan/s<first>-s<last>-<topic>.md` ("PLAN §5.7" is in `plan/s05-…`).
- `sdk/python/API.md` → `sdk/python/api/s<first>-s<last>-<topic>.md` ("API.md section 6" is in `s05-s06-…`).
- `PROGRESS.md` holds only the state and what is next; finished work is in `progress/`.

Keep it that way: when a document passes about 12 KB, split it by topic, keep its numbering, and leave an index at the old path. Put new text in the topic file, never in the index.

## Start of every session
1. Read `PROGRESS.md` and pick the next task listed there. One task per session.
2. Leave the repo green: `cargo fmt --all`, `cargo clippy --workspace --all-targets`, `cargo test --workspace` all pass.
3. Update `PROGRESS.md` (state, next, open questions) before stopping; move finished items to `progress/`.

## Commands
- Build: `cargo build --workspace`
- Test: `cargo test --workspace`
- Lint: `cargo clippy --workspace --all-targets` (CI runs it with `-D warnings`)
- Format: `cargo fmt --all`
- Licences/advisories: `cargo deny check` (needs `cargo install cargo-deny`)

## Windows development notes
- Run cargo from PowerShell, not Git Bash (Git Bash's `link` shadows the MSVC linker).
- This machine sets `CC=gcc` globally; unset it for the shell first: `Remove-Item Env:CC -ErrorAction SilentlyContinue`. Otherwise the bundled SQLite is compiled with gcc and fails to link (`___chkstk_ms`, `__isnan`).
- If the checkout path is long, set a short `CARGO_TARGET_DIR` (Windows 260-char path limit breaks build-script linking with `LNK1104`). Use a different one per parallel agent/worktree.
- A global Stop hook in the owner's `~/.claude/settings.json` (D71, D72) deletes every cargo `target` folder after each Claude Code turn, so each turn's first build is a full rebuild. Don't rely on build artifacts surviving between turns.
- Record every design or process decision in the newest `decisions/D…` file (rules in `DECISIONS.md`).

## Architecture rules (do not break)
- `belaydb-core` does I/O only through `belaydb-storage` (DECISIONS D33). Time only via `belaydb_core::Clock`, randomness only via `belaydb_core::RandomSource`. `clippy.toml` bans `SystemTime::now`, `Instant::now` and `thread::sleep` elsewhere. The only exemptions are the sanctioned implementations, marked with `#[allow(clippy::disallowed_methods)]` and a comment.
- The Rust core never calls user code. SDKs run user functions and report results to the core (PLAN.md §5.2).
- Payloads are opaque bytes plus an encoding tag; the core never interprets them.
- No `unsafe` (workspace lint `unsafe_code = "forbid"`). Revisit only for the fault-injecting VFS, with a written justification.
- No telemetry, no network calls, no logging of payloads.

## Testing rules
- Every guarantee in `spec/guarantees.md` must end up with at least one test that checks it; reference the guarantee ID (G1..G11) in the test name or doc comment.
- Write the test first when fixing a bug. Every simulator-found bug gets its seed checked in as a regression test.
- Any randomized test must print its seed on failure.

## Style
- Explain *why* in comments where the reason is not obvious from the code (durability and ordering decisions especially).
- Prefer returning errors over panicking; `unwrap` is linted.
- The project is named belaydb (DECISIONS D64): crates `belaydb-*`, Python package `belaydb`.
