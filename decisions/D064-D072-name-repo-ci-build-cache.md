# Decisions: Name, repository, CI, build cache

Index and rules: [`DECISIONS.md`](../DECISIONS.md).

## Name and repository (2026-12-19)

**D64. Project name: belaydb.** Checked 27 candidates against crates.io, PyPI and npm; 11 were free on all three. Chose `belaydb`: free on all registries including every sub-crate name (`belaydb-core`, `-storage`, `-sim`, `-cli`), no GitHub repository with that name, and a web search found no software using it. Meaning: a belay is the rope system that catches a climber who falls, which is what the engine does for a crashed workflow. Rejected: `duralite` (descriptive, but 4 GitHub repos already use it), `steplite` (5 repos), and taken names such as `cairn`, `ratchet`, `keel`, `belay`. Not done: a formal trademark search. Crates, folders, the Python package and docs were renamed; crate names inside older entries of this log were updated to match the code.

**D65. Code of Conduct contact: hany.sohi@gmail.com** (given by you for this purpose).

**D66. GitHub repository created private.** Publishing the code is easy to do later and hard to undo; a private repo still runs CI. Make it public when you are ready (Settings → General → Change visibility, or `gh repo edit --visibility public --accept-visibility-change-consequences`).

## First CI run (2026-12-19)

The first CI run on GitHub passed on Linux, macOS and Windows (fmt, clippy, all tests, wheels, docs) and failed three jobs. Fixes:

**D67. Security fix: upgrade to `rusqlite` 0.44 (bundled SQLite 3.55.0); minimum Rust raised from 1.85 to 1.89.** `cargo deny` reported RUSTSEC-2026-0459 / CVE-2026-119375: SQLite before 3.54.0 can return uninitialized memory when it opens a database together with a `-wal` file of a different page size. Exposure is local (an attacker must plant crafted files that the engine then opens), but a rigor-first engine should not ship a known CVE, and we have no users who depend on the old minimum Rust. The patched crates need Rust 1.88-1.89. Rejected: suppressing the advisory in `deny.toml` (would hide exactly what that job exists to catch); pinning a system SQLite (loses the "same tested SQLite everywhere" property, D31). The benchmark results in `bench/` were measured before the upgrade and say so.

**D68. Python floor raised from 3.9 to 3.11 (`abi3-py311`).** 3.9 and 3.10 are end-of-life, and GitHub's Ubuntu 26.04 runner no longer offers 3.9. The oldest-Python test job runs on `ubuntu-24.04` so it does not break again when the default image drops another version.

**D69. Model test uses the `entry` API.** Clippy in Rust 1.89 flags `contains_key` followed by `insert`; newer clippy did not. CI's minimum-version job exists to catch exactly this.

**D70. Repository made public (you, 2026-12-19).** Supersedes the private default in D66. Checked first: no uncommitted work, no credentials in any commit, and the only email in files and commit authors is the contact address you chose.

**D71. Build cache removed after every Claude Code turn (you asked: it was filling the C: drive).** A Stop hook in the machine-local `.claude/settings.local.json` runs `.claude/clean-build-cache.ps1`, which deletes regenerable build output: the repo's `target/`, `CARGO_TARGET_DIR`, Claude scratchpad build folders, and `%TEMP%\eng-*` agent folders (git worktrees only if fully merged and clean). It keeps `~/.cargo/registry` (downloaded sources). Both files are gitignored because the paths are specific to this machine. Cost: the first build of every turn is a full rebuild (about 1-2 minutes here). Rejected for now: moving builds to another drive with more space (F: has ~277 GB free), which would keep incremental builds fast; easy to switch to if rebuild time becomes annoying.

**D72. Build-cache cleanup made global, for every Rust project (you asked).** Replaces D71's project-only hook, so it no longer depends on any session remembering to set it up. A Stop hook in your `~/.claude/settings.json` runs `~/.claude/scripts/clean-rust-build-cache.ps1` after every turn in every project. It finds cargo build folders by cargo's own marker file (`.rustc_info.json`) in the current project, `CARGO_TARGET_DIR` and `%TEMP%`, so it never deletes source code, and it skips a build folder that a cargo build is using at that moment (cargo locks `.cargo-lock` while building), so a build in another session is not broken. Tested: deleted a finished build folder, kept a locked one, deleted that one once released; a run takes about 1 second. Still kept: `~/.cargo/registry`.
