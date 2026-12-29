# Changelog

All notable changes, by release. Versions follow [Semantic Versioning](https://semver.org): before 1.0, a new minor version (0.2) may change the API, a patch version (0.1.1) doesn't.

**Database files.** A newer version upgrades a database when the application opens it; an older version refuses a newer file. This holds from 0.1.0 on.

## Unreleased

- A step can say "not yet": `raise belaydb.NotYet(60, timeout=3 * 24 * 3600)` (Python) or `throw new NotYet(60_000, { timeoutMs })` (TypeScript) executes it again later, without a failure, a used-up retry or an entry in the history. See [Waiting for something outside](https://github.com/rimRasen/belaydb/blob/main/docs/src/python.md#waiting-for-something-outside).
- `job_watcher.py` uses it, so it needs this version.
- Rust crates: `Engine::postpone_step` and `postponed_until`; `WaitingStep` has `not_yet`.
- **When you upgrade:** the database gets format 13, which 0.3.0 can't read.

## [0.3.0] - 2026-12-29

- Changing workflow code while runs are unfinished: `if belaydb.patched("name"):` (Python; `patched_async` in async workflows) and `await patched("name")` (TypeScript). Runs that were already past that point keep the old code, all others take the new. `belaydb show` lists the changes that a run took. See [Changing workflow code](https://github.com/rimRasen/belaydb/blob/v0.3.0/docs/src/changing-code.md).
- Schedules: `app.schedule("weekly", "0 8 * * MON", workflow, timezone="Europe/Berlin")` starts a workflow by the calendar, one run per planned time with any number of workers. Also `app.unschedule`, `app.schedules`, and the commands `belaydb schedules` and `unschedule`. See [Schedules](https://github.com/rimRasen/belaydb/blob/v0.3.0/docs/src/schedules.md).
- Example `job_watcher.py`: watches the GitHub jobs of a commit for days, and restarts those that never got a machine. It also tells you when a run waits for your approval. The Python guide explains how to wait for something outside.
- `belaydb backup app.db copy.db` saves a complete, checked copy while workers run. The [backup guide](https://github.com/rimRasen/belaydb/blob/v0.3.0/docs/src/backup.md) also covers restoring, and Litestream with measured results.
- Workflows that run for months: `belaydb.continue_as_new(...)` (Python) and `await continueAsNew(...)` (TypeScript) go on in a fresh round, as the same run but with new arguments and an empty history. See [Workflows that run for months](https://github.com/rimRasen/belaydb/blob/v0.3.0/docs/src/long-running.md).
- Fixed: opening an existing database waited for its write lock, although there was nothing to change. A worker that restarted while others wrote to a slow disk could fail to start with "database is busy".
- Rust crates: `lookup_step`, `find_step` and `recorded_from` take a lease or an ID (`RunRef`), `step_idempotency_key` also takes the round, `Lease` and `WorkflowInfo` have a `round`.
- Example: an AI agent that survives being killed, `sdk/python/examples/durable_agent.py`.
- **When you upgrade:** stop every process that uses the database first, and make a copy of the file. It is upgraded (to format 12) when the new version opens it, and 0.2.0 can't read it afterwards. Runs of 0.1.0 and 0.2.0 continue where they were.

## [0.2.0] - 2026-12-22

**If you use 0.1.0, upgrade:** it can lose data or damage the file when Python's `sqlite3` opens the same file in the same process (Linux and macOS). Read "When you upgrade" below first.

- Messages: `belaydb.send` and `belaydb.recv` in workflows, `app.send` and `handle.send` outside. A run that waits uses no worker. See [Messages, child workflows, queues](https://github.com/rimRasen/belaydb/blob/v0.2.0/docs/src/messaging.md).
- Child workflows: `belaydb.start_child`, `child.result()`. Cancelling a run now also cancels its unfinished children.
- Queues with a limit on running workflows and on starts per period: `app.queue`, `app.start(..., queue=...)`.
- Transaction steps: `@app.transaction_step()` writes to your own tables in the same file, and those writes and the step's result are saved together, exactly once. Also `app.transaction()`, `app.query()`, `SqlError`. See [Your own tables](https://github.com/rimRasen/belaydb/blob/v0.2.0/docs/src/transactions.md). Table names of belaydb and names that start with `belaydb_` are reserved.
- Sleeps in parallel branches overlap: two parallel sleeps of an hour take one hour, not two. A sleeping branch no longer interrupts steps in other branches.
- TypeScript SDK for Node 22.13 and newer, with the same features. Not on npm yet. See [the guide](https://github.com/rimRasen/belaydb/blob/v0.2.0/docs/src/typescript.md).
- Deleting old runs: `app.prune(older_than=...)`, `belaydb prune DB --older-than 30d`, and the App option `retention`, with which workers do it by themselves. Nothing is deleted unless you ask for it. See [Deleting old runs](https://github.com/rimRasen/belaydb/blob/v0.2.0/docs/src/retention.md).
- Traces and metrics through your own OpenTelemetry: `telemetry=True` in Python (`pip install 'belaydb[otel]'`), `telemetry: otel` in TypeScript. Off by default; belaydb itself sends nothing. See [Traces and metrics](https://github.com/rimRasen/belaydb/blob/v0.2.0/docs/src/telemetry.md).
- `belaydb.current_workflow_id()`, `WaitTimeoutError`; the command `belaydb queues`; `show` lists waiting steps and unread messages.
- **Fixed: lost calls and damaged files when Python's `sqlite3` opens the same file in the same process** (Linux). On macOS belaydb now notices that its log was deleted and raises the new `DatabaseReplacedError`. It is still not allowed, see [the Python guide](https://github.com/rimRasen/belaydb/blob/v0.2.0/docs/src/python.md#durability-settings).
- **Fixed: `sys.exit()` in a workflow or step made the worker run it again without end**, hundreds of times a second; in a parallel branch it froze all async runs of the worker. The run now fails with `SystemExit`. The log event `run_interrupted` is gone.
- Fixed: `app.close()` in Python left the file open until the garbage collector ran, if a worker had run before.
- Fixed: when several processes created the same new database at the same moment, some failed with "database is busy" or "not created by this engine". They now wait for each other.
- Fixed: a parallel branch that belaydb stopped, for example after its worker had lost the run, could show up in the log as "Task exception was never retrieved". Errors of your own code are still reported.
- **When you upgrade from 0.1.0:** stop every process that uses the database first. The file is upgraded when the new version opens it, and 0.1.0 can't read it afterwards. Runs continue where they were. `queue` is now a parameter of `app.start` itself, so a workflow function with a parameter of that name can no longer get it by keyword.

## [0.1.0] - 2026-12-21

First release.

- Python SDK: workflows and steps as decorated functions, sync and `async`; parallel branches; retries with backoff; durable sleep; step timeouts (`async` steps); idempotent start by workflow ID; cancellation; retry of failed runs; a manual clock for tests; structured logs.
- Recovery after a crash through leases, with several worker processes on one database file.
- Changed code is detected: a run fails with a `DivergenceError` rather than getting the result of another step, or of the same step with other arguments.
- `belaydb` command line: `list`, `show`, `stats`, `cancel`, `retry`.
- Rust crates `belaydb-core` (the engine), `belaydb-storage`, and `belaydb` (the command line).

[0.3.0]: https://github.com/rimRasen/belaydb/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/rimRasen/belaydb/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/rimRasen/belaydb/releases/tag/v0.1.0
