# Decisions: documentation site and repository hygiene (agent/docs)

Made by the docs agent on 2026-12-19 under the standing instruction to keep
working without asking. Each can be reversed; the lead merges these into
`DECISIONS.md` as it sees fit.

**DOC1. mdBook for the docs site, in `docs/`, built to `docs/book/` (ignored by git).**
Why: PLAN.md §8 and §11 already name mdBook; it is the Rust ecosystem norm,
a single binary, and needs no JavaScript toolchain. Rejected: Docusaurus /
MkDocs (extra Node or Python toolchain for a Rust project), rustdoc only
(API reference, not a guide).

**DOC2. The guarantees page includes `spec/guarantees.md` verbatim with `{{#include}}`.**
Why: one source of truth; the spec cannot drift from the published page.
Rejected: copying the text (drifts), moving the spec into `docs/` (the spec
belongs at the repository root where code reviews see it).

**DOC3. Seven pages, in reading order: Introduction, Concepts, Guarantees, Architecture, Storage design, Comparison, Roadmap.**
Concepts comes before Guarantees because the spec uses terms (fsync, lease,
divergence) a newcomer needs first. The Concepts page expands PLAN.md §4 and
adds a few terms the other pages rely on (transaction/savepoint, group
commit, wall-clock vs monotonic time, durable timer).

**DOC4. Every page marks what exists vs what is planned.**
Why: the project is pre-alpha; docs that describe the plan as if it were
shipped would undermine the rigour-first positioning. The Introduction leads
with "nothing usable yet" and a "when NOT to use it" list.

**DOC5. Comparison page uses only facts from PLAN.md §2, with no numbers.**
Where §2 is silent (for example how Restate and Hatchet store state) the page
says "not covered by our research" instead of guessing. It tells readers to
pick another engine if they need one today, and states that the rigour claim
is a plan until the correctness report exists. A note says the page must be
re-checked with citations before v0.1 (M7).

**DOC6. Storage page written from the code, not the plan.**
Every pragma, default, refusal, error variant and schema column was checked
against `crates/belaydb-storage/src/`. Where the code and PLAN.md's schema
sketch differ (for example no `running` status, no `error` column, steps rows
only for finished steps), the page follows the code.

**DOC7. Code of Conduct adopts Contributor Covenant 2.1 by reference, with a contact placeholder.**
Why: as instructed; avoids carrying a large copied text. The contact address
is `[CONTACT EMAIL TO BE ADDED]` and must be filled in by the owner before
the repository is public.

**DOC8. Security reports go through GitHub private security advisories.**
No email address is published (none exists yet). SECURITY.md also warns that
database files may hold secrets and states the actual file-permission
behaviour (0600 on Unix only).

**DOC9. Issue forms (YAML) with blank issues disabled.**
The bug form asks for the guarantee ID, OS and file system, and the
`synchronous` setting, because those decide whether a durability report is
in scope (assumptions A1–A3). It warns against attaching database files.
No contact links in `config.yml` yet, because there is no repository URL.

**DOC10. PR template checklist mirrors CLAUDE.md's rules.**
Green fmt/clippy/test, test-first for bugs, guarantee IDs in tests, seeds,
spec and DECISIONS updates, docs build, architecture rules.

**DOC11. Docs CI builds only, on Ubuntu, installing mdbook with `cargo install --locked`.**
Why: no deploy until the public repository exists (D17). `cargo install`
with `Swatinem/rust-cache` avoids trusting a third-party mdbook action.
Rejected: `peaceiris/actions-mdbook` (extra third-party action), deploying to
GitHub Pages now (no repository). mdbook version is not pinned; pin it if a
future release breaks the build.

**DOC12. `book.toml` has no repository URL or edit links yet.**
They are added once the repository exists and is named.
