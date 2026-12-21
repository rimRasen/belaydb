# Finished work: M6 onward

Current state and next task: [`PROGRESS.md`](../PROGRESS.md).

- **M6 Operator tooling (D114-D120).** `belaydb list / show / stats / cancel / retry`, with `--json`; in the Rust crate `belaydb-cli` and in the Python wheel. Engine reads for it: `RunState`, `list_runs`, `run_ids`, `count_runs`, `inspect`; `StoreConfig::must_exist`. Structured log records (`record.belaydb`) and `JsonLogFormatter` in the Python SDK. Docs: `docs/src/cli.md`. **M6 complete.**
- **M7 v0.1 release (D121-D133).** Argument fingerprints (schema v5, G10); runs given up by the engine are logged; real attempt counts in `StepError`; longer Python crash test (5.4 kills per run instead of 1.5). `release.yml` (7 wheels, sdist, 3 crates, trusted publishing), docs site workflow, `RELEASING.md`, `CHANGELOG.md`, package metadata, version 0.1.0. README quickstart that is itself a test, new comparison page, stale docs fixed, `CLAUDE.md` rewritten. Published on 2026-12-21; the crates by hand, PyPI through `release.yml`. Checked afterwards on Windows: `pip install` and `cargo install` in empty folders, quickstart killed and continued. **M7 complete.**
