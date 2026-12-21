# Decisions: Power-loss testing (M3)

Index and rules: [`DECISIONS.md`](../DECISIONS.md).

## Power-loss testing, M3 part 2 (2026-12-19)

**D73. Power loss is simulated with LazyFS, in CI on Linux.** Chosen over a fault-injecting SQLite file layer for now because it needs no `unsafe` code and tests the real path through SQLite and the OS file API. Pinned to LazyFS 0.3.1 (commit 045a0b3, MIT) so the fault model can't change under us. Runs in its own `power-loss` workflow on `ubuntu-24.04` on every push. Not run locally: WSL here would need `sudo apt install` (a password), and CI gives a public record anyway.

**D74. Every power-loss result is paired with a negative control.** The same loop with `synchronous=NORMAL` must lose acknowledged writes, and the workflow fails if it doesn't. It runs before the real test. Without it, a passing test could just mean the harness can't see loss. First run: NORMAL lost writes in 29 of 30 power cuts; FULL kept all 93,169 acknowledged writes across 100 cuts.

**D75. One power cut = kill the writer, then `lazyfs::clear-cache`, then wait for LazyFS's `finished::clear-cache` reply** before reopening. Killing first means nothing writes between the cut and the check; waiting for the reply means verification never races the cache drop. The test verifies after every cut (not only at the end) so a loss is pinned to its iteration.

**D76. Tests needing LazyFS are `#[ignore]`d and run with `--ignored` by the workflow,** rather than skipping silently when LazyFS is missing, so a normal `cargo test` never reports a power-loss test as passed when it did not run.

**D77. Correctness report started** (`docs/src/correctness.md`): what was tested, numbers with the CI run they came from, the negative control, and an explicit "not covered" list (lying disks, directory-entry durability, torn writes, crash during open under power loss, macOS/Windows, the engine layer).

**D78. Two CI setup fixes worth remembering:** GitHub rejects `runner.temp` in job-level `env` (set paths in a step via `$GITHUB_ENV`); LazyFS's mount script always passes FUSE `allow_other`, which needs `user_allow_other` in `/etc/fuse.conf` for a non-root user.
