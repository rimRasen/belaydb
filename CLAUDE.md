# CLAUDE.md

belaydb: durable execution on a single SQLite file. Rust core, Python SDK, later TypeScript.
The product is the set of promises in `spec/guarantees.md` and the evidence for them. When speed, features or convenience conflict with a promise, the promise wins.

## How to work here
- Start with `PROGRESS.md`: current state, what is next, open questions. Keep it current; finished work moves to `progress/`.
- Decide and carry on. Design and process choices are yours: record each in the newest `decisions/D…` file (what, why, what was rejected; rules in `DECISIONS.md`) instead of asking. The owner is needed for accounts, credentials, money, and releases.
- Pushing a `v*` tag publishes to PyPI and crates.io, and a published version can never be replaced. Do it only when the owner asks for that release.
- Finish what was asked, across as many steps as it takes. Commit to `main` when the checks below pass, push, and confirm that CI is green.
- Parallel agents: give each its own files and its own `CARGO_TARGET_DIR`. Check their results yourself.

## Finding things
Root files are short indexes. The text is next to them, split by topic, with number ranges in the file names. Read only what you need.
- `DECISIONS.md` → `decisions/`. One entry: `grep -n "D36\." decisions/*.md`.
- `PLAN.md` → `plan/` ("PLAN §5.7" is in `plan/s05-…`).
- `sdk/python/API.md` → `sdk/python/api/`. This is the contract: if code and contract disagree, one of them is a bug.

New text goes in the topic file, not the index. Split a document at about 12 KB, and keep its numbering.

## Checks
All of these pass before a commit:

```
cargo fmt --all --check
cargo clippy --workspace --all-targets    # with RUSTFLAGS="-D warnings", like CI
cargo test --workspace
```

Python, in `sdk/python`, in a virtual environment with `maturin` and `pytest`: `maturin develop`, then `pytest`. Run `maturin develop` again after every change to Rust code, or the tests use the old engine.

CI also runs `cargo deny`, the power-loss test (Linux only), and nightly runs with many more random cases.

## Rules that protect the guarantees
- `belaydb-core` does I/O only through `belaydb-storage`, reads time only through `Clock`, and gets randomness only through `RandomSource`. Otherwise the simulator can't reproduce a run. `clippy.toml` enforces the time part.
- The core never calls user code and never interprets payloads: they are bytes plus an encoding tag. SDKs run the functions and report the results.
- No `unsafe`, no network calls, no telemetry except to the OpenTelemetry that the user sets up and asks for (D194). Payloads never go into logs or, unless asked for, into command output.
- A migration that is on `main` is never edited. Add a new one, with a test that upgrades a database from the version before.
- Every guarantee has a test that names it (`g3_…`, or G3 in the doc comment). Fix a bug by first writing the test that fails.
- Randomized tests print their seed on failure. A seed that found a bug becomes a regression test.
- A test that can't fail proves nothing: for a new checker, plant a bug and see it caught.
- Docs claim only what a test or a measurement shows, and say what is not covered.
- Comments say why, above all for durability and ordering.

## This Windows machine
- Run cargo from PowerShell: in Git Bash, `link` is the wrong program.
- `CC=gcc` is set globally and breaks the SQLite build. First: `Remove-Item Env:CC -ErrorAction SilentlyContinue`.
- Set a short `CARGO_TARGET_DIR`, or long paths fail with `LNK1104`.
- When a Claude Code turn ends and the drive has less than 30 GB free, a global hook deletes cargo's build folders (D72, D134). The next build is then a full one; otherwise builds stay incremental.
- The fork and power-loss tests can't run here; CI runs them.
