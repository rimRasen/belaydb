# Changelog

All notable changes, by release. Versions follow [Semantic Versioning](https://semver.org): before 1.0, a new minor version (0.2) may change the API, a patch version (0.1.1) doesn't.

**Database files.** A newer version upgrades a database when the application opens it; an older version refuses a newer file. This holds from 0.1.0 on.

## [Unreleased]

## [0.1.0] - not released yet

First release.

- Python SDK: workflows and steps as decorated functions, sync and `async`; parallel branches; retries with backoff; durable sleep; step timeouts (`async` steps); idempotent start by workflow ID; cancellation; retry of failed runs; a manual clock for tests; structured logs.
- Recovery after a crash through leases, with several worker processes on one database file.
- Changed code is detected: a run fails with a `DivergenceError` rather than getting the result of another step, or of the same step with other arguments.
- `belaydb` command line: `list`, `show`, `stats`, `cancel`, `retry`.
- Rust crates `belaydb-core` (the engine), `belaydb-storage`, and `belaydb` (the command line).

[Unreleased]: https://github.com/rimRasen/belaydb/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/rimRasen/belaydb/releases/tag/v0.1.0
