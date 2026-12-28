# belaydb Python API (contract)

This is the contract for the Python SDK (milestone M5). The implementation in
`python/belaydb/` must behave as written here, and the black-box tests in
`tests/` are written from this file alone. Where this file and the code
disagree, one of them is a bug: fix the code or change this file on purpose,
never silently.

Layers:

- `belaydb._native` (Rust, PyO3): thin bindings to the engine. Typed in
  `python/belaydb/_native.pyi`. Not public API.
- `belaydb` (pure Python): everything below.

## Sections

Code and tests cite these as "API.md section N". Read only the file you need.

| Section | File |
|---|---|
| 1 Quick example, 2 `App` | [`api/s01-s02-example-and-app.md`](api/s01-s02-example-and-app.md) |
| 3 Defining workflows and steps (names, identity, retry, timeout, JSON) | [`api/s03-workflows-and-steps.md`](api/s03-workflows-and-steps.md) |
| 4 Starting and observing runs (`start`, handles, history) | [`api/s04-starting-and-observing-runs.md`](api/s04-starting-and-observing-runs.md) |
| 5 Durable sleep and suspension, 6 Workers (leases, idle, stop) | [`api/s05-s06-sleep-and-workers.md`](api/s05-s06-sleep-and-workers.md) |
| 7 Async workflows, parallel branches | [`api/s07-async-and-parallel-branches.md`](api/s07-async-and-parallel-branches.md) |
| 8 Errors, 9 Testing support, 10 Helpers, 11 Limits | [`api/s08-s11-errors-testing-helpers.md`](api/s08-s11-errors-testing-helpers.md) |
| 12 Messages, 13 Child workflows, 14 Queues | [`api/s12-s14-messages-children-queues.md`](api/s12-s14-messages-children-queues.md) |
| 15 Your own tables, transaction steps | [`api/s15-transactions.md`](api/s15-transactions.md) |
| 16 Deleting old runs (`prune`, `retention`) | [`api/s16-retention.md`](api/s16-retention.md) |
| 17 Telemetry (OpenTelemetry) | [`api/s17-telemetry.md`](api/s17-telemetry.md) |
| 18 Changing workflow code (`patched`) | [`api/s18-changing-code.md`](api/s18-changing-code.md) |
| 19 Schedules (cron) | [`api/s19-schedules.md`](api/s19-schedules.md) |
| 20 Going on in a fresh round (`continue_as_new`) | [`api/s20-continue-as-new.md`](api/s20-continue-as-new.md) |
| 21 A step that says "not yet" (`NotYet`) | [`api/s21-not-yet.md`](api/s21-not-yet.md) |
