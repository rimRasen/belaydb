# Finished work: M6 onward

Current state and next task: [`PROGRESS.md`](../PROGRESS.md).

- **M6 Operator tooling (D114-D120).** `belaydb list / show / stats / cancel / retry`, with `--json`; in the Rust crate `belaydb-cli` and in the Python wheel. Engine reads for it: `RunState`, `list_runs`, `run_ids`, `count_runs`, `inspect`; `StoreConfig::must_exist`. Structured log records (`record.belaydb`) and `JsonLogFormatter` in the Python SDK. Docs: `docs/src/cli.md`. **M6 complete.**
