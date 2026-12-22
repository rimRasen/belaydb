# Contributing

Thanks for your interest. The project is in **alpha**: APIs may change before
1.0. Database files are upgraded in place. Bug reports, questions and design feedback are
welcome now; larger code contributions are easiest after you open an issue to
discuss them.

Start with:

- `PLAN.md`: what we are building and why.
- `spec/guarantees.md`: the promises the engine makes. Changes there are the
  most important changes in the project.
- `PROGRESS.md`: what is done and what is next.
- `DECISIONS.md`: index of past decisions (in `decisions/`), with reasons and
  rejected alternatives.
- `docs/`: the documentation book (`mdbook build docs` or `mdbook serve docs`).

## Building and testing

You need a stable Rust toolchain (minimum supported version: 1.89).

```sh
cargo build --workspace
cargo test --workspace
cargo clippy --workspace --all-targets   # CI runs this with -D warnings
cargo fmt --all
cargo deny check                         # licences and advisories; cargo install cargo-deny
```

The Python SDK: see [`sdk/python/DEVELOPING.md`](sdk/python/DEVELOPING.md).
Releases: see [`RELEASING.md`](RELEASING.md).

Documentation:

```sh
cargo install mdbook --locked
mdbook build docs        # output in docs/book/ (ignored by git)
```

### Windows notes

- Run cargo from PowerShell, not Git Bash: Git Bash's `link` shadows the
  MSVC linker.
- If your environment sets `CC=gcc` globally, unset it in the shell first
  (`Remove-Item Env:CC -ErrorAction SilentlyContinue`). Otherwise the bundled
  SQLite is compiled with gcc and fails to link.
- If your checkout path is long, set a short `CARGO_TARGET_DIR` (for example
  `$env:CARGO_TARGET_DIR = "C:\t\engine"`). The Windows 260-character path
  limit otherwise breaks build-script linking with `LNK1104`.

## Rules every change follows

**Leave the repository green.** `cargo fmt --all`, `cargo clippy --workspace
--all-targets` (no warnings) and `cargo test --workspace` must pass.

**Tests for guarantees.** Every guarantee in `spec/guarantees.md` (G1 to G11)
must end up with at least one test that checks it. Reference the guarantee ID
in the test name or doc comment, for example `fn g11_unc_paths_are_refused()`.

**Bugs: test first.** When fixing a bug, first write a test that fails
because of it, then fix it.

**Seeds.** Any randomized test must print its seed on failure, so the failure
can be reproduced. Every bug found by the simulator gets its seed checked in
as a regression test.

**Architecture rules** (details in `CLAUDE.md` and the Architecture page of
the book):

- `belaydb-core` does I/O only through `belaydb-storage`. Time only through the `Clock` trait, randomness
  only through `RandomSource`. Clippy bans `SystemTime::now`, `Instant::now`
  and `thread::sleep` elsewhere.
- The Rust core never calls user code; SDKs run user functions and report
  results.
- Payloads are opaque bytes plus an encoding tag.
- No `unsafe`, no network calls, no telemetry except to the user's own OpenTelemetry if they ask for it (D194), no logging of payloads.
- Prefer returning errors to panicking; explain *why* in comments where the
  reason is not obvious, especially for durability and ordering decisions.

**Decisions.** If your change makes a design or process decision, add an
entry to the newest `decisions/D…` file (rules in `DECISIONS.md`): what, why,
and what was rejected.

## Workflow

1. Open an issue (or comment on one) describing the change, unless it is a
   small fix.
2. Create a branch from `main`.
3. Write or extend tests first, then implement.
4. Run the commands above.
5. Open a pull request and fill in the checklist in the template.

Contributions are dual-licensed under MIT or Apache-2.0, the same as the
project, unless you state otherwise.

Everyone taking part is expected to follow the
[Code of Conduct](CODE_OF_CONDUCT.md). Security problems go through the
process in [SECURITY.md](SECURITY.md), not public issues.
