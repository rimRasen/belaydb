## What and why

<!-- What does this change do, and why is it needed? Link the issue if there is one. -->

## Checklist

- [ ] `cargo fmt --all`, `cargo clippy --workspace --all-targets` (no warnings) and `cargo test --workspace` pass locally.
- [ ] New behaviour has tests; a bug fix starts with a test that failed before the fix.
- [ ] Tests that check a guarantee reference its ID (G1..G11) in the test name or doc comment.
- [ ] Randomized tests print their seed on failure; simulator-found bugs have their seed checked in.
- [ ] `spec/guarantees.md` updated if the change affects what the engine promises.
- [ ] Newest `decisions/D…` file updated if this makes a design or process decision (what, why, rejected alternatives).
- [ ] Docs (`docs/`) updated if user-visible behaviour changed; `mdbook build docs` succeeds.
- [ ] No `unsafe`, no direct clock/sleep/randomness outside the sanctioned implementations, no payload logging.
