# Database schema

The tables behind [Storage design](storage.md).

## Tables and versioning

**Ownership.** Every database the engine creates has
`PRAGMA application_id = 0x44455831` (ASCII `DEX1`). On open:

- an unmarked file is accepted only if it is completely empty, and is then
  marked;
- a file with another application ID, or an unmarked file with content, is
  refused (`ForeignDatabase`), so the engine never migrates someone else's
  database by accident.

**Versioning.** `PRAGMA user_version` holds the schema version. Migrations
only go forward. Each migration runs in the same transaction as its version
bump, so a crash mid-migration leaves the previous version intact. The whole
migration runs under `BEGIN IMMEDIATE`, so two processes opening the same new
file cannot both run it: the second waits, then sees the new version and does
nothing. A file written by a newer engine is refused (`SchemaTooNew`), never
"downgraded". Released migrations are never edited; changes are appended.

**Schema v1** (all tables `STRICT`, so SQLite enforces column types):

`workflows`: one row per run.

| Column | Notes |
|---|---|
| `id` | Workflow ID, primary key |
| `name` | Workflow function name |
| `status` | `pending`, `completed`, `failed` or `cancelled` (CHECK constraint) |
| `input`, `input_encoding` | Opaque payload and its encoding tag |
| `output`, `output_encoding` | Opaque result and its encoding tag |
| `attempt` | Non-negative counter |
| `lease_owner`, `lease_expires_at_ms` | Both set or both null (CHECK constraint) |
| `created_at_ms`, `updated_at_ms` | Wall-clock milliseconds |

Index `workflows_by_status_lease (status, lease_expires_at_ms)` serves "find
runnable work".

There is deliberately **no `running` or `sleeping` status**. A pending
workflow with an unexpired lease is running; one with a timer row is
sleeping. Fewer stored states mean fewer contradictory combinations to get
wrong.

`steps`: one row per **finished** step. The row *is* the checkpoint (G3): a
step without a row has not finished.

| Column | Notes |
|---|---|
| `workflow_id`, `branch`, `idx` | Primary key; `branch` is `''` for the main line or a path such as `1.0` for a parallel branch (schema v3); `idx >= 0`; deleting the workflow deletes its steps |
| `name` | Step name, used for divergence detection (G10) |
| `outcome` | `ok` or `err` |
| `payload`, `encoding` | Opaque result or error, and its encoding tag |
| `attempts` | At least 1 |
| `finished_at_ms` | Wall-clock milliseconds |

`timers`: suspended runs (durable sleeps and retry delays). A run is not claimable while it has a timer in the future.

| Column | Notes |
|---|---|
| `workflow_id`, `branch`, `idx` | Primary key; deleting the workflow deletes its timers |
| `wake_at_ms` | Wall-clock deadline, indexed by `timers_by_wake` |

`step_failures` (schema v2): failure counts of steps waiting to be retried.

| Column | Meaning |
|---|---|
| `workflow_id`, `branch`, `idx` | Primary key |
| `name` | Step name, checked for divergence like a checkpoint's |
| `failures` | Failed executions so far (≥ 1) |
| `last_error`, `last_error_encoding` | The most recent error payload |
| `updated_at_ms` | Time of the last failure |

A row exists only between a step's first failure and its final outcome (success or giving up), when it is deleted.

`steps` and `timers` are `WITHOUT ROWID` tables, stored directly in
primary-key order.
