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

**Current schema, v13** (all tables `STRICT`, so SQLite enforces column types):

`workflows`: one row per run.

| Column | Notes |
|---|---|
| `id` | Workflow ID, primary key |
| `name` | Workflow function name |
| `status` | `pending`, `completed`, `failed` or `cancelled` (CHECK constraint) |
| `input`, `input_encoding` | Opaque payload and its encoding tag |
| `output`, `output_encoding` | Opaque result and its encoding tag |
| `attempt` | Non-negative counter |
| `wake_at_ms` | Deadline of a suspended run (durable sleep or retry delay), else null; not claimable before it (v4) |
| `waiting` | 1 while the run is parked until a message or the end of another run, 0 if it only sleeps (v6). Only such a run is woken by one; its `wake_at_ms` is then the earliest timeout |
| `round` | Which round the run is in, from 1 (`continue_as_new`, v12). `steps` and the other tables of its history only hold the current one |
| `first_input`, `first_input_encoding` | The input of round 1, set from round 2 on: starting the same ID again compares with it (v12) |
| `parent_id` | The run that started it as a child, else null (v7) |
| `queue` | Its queue, else null (v8) |
| `first_claimed_at_ms` | When it first started, for the rate limit; only set in queues (v8) |
| `recoveries` | Takeovers of an expired lease since the run last made progress (v4) |
| `lease_owner`, `lease_expires_at_ms` | Both set or both null (CHECK constraint) |
| `created_at_ms`, `updated_at_ms` | Wall-clock milliseconds |

Three partial indexes serve "find runnable work", one for each way a pending
run can be claimable (v4). A partial index holds only the rows that match its
condition, so finished runs cost nothing here, and a poll does not read the
runs that are still sleeping.

| Index | Rows | Order |
|---|---|---|
| `workflows_free` | No lease, no deadline | `created_at_ms, id`, the claim order |
| `workflows_waking` | Has a deadline | `wake_at_ms` |
| `workflows_leased` | Leased | `lease_expires_at_ms` |

There is deliberately **no `running` or `sleeping` status**. A pending
workflow with an unexpired lease is running; one with a deadline ahead
is sleeping. Fewer stored states mean fewer contradictory combinations to get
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
| `fingerprint` | Hash of the arguments, made by the SDK, compared on lookup (G10); empty if the SDK gave none (schema v5) |

`step_failures` (schema v2): failure counts of steps waiting to be retried.

| Column | Meaning |
|---|---|
| `workflow_id`, `branch`, `idx` | Primary key |
| `name` | Step name, checked for divergence like a checkpoint's |
| `failures` | Failed executions so far (≥ 1) |
| `last_error`, `last_error_encoding` | The most recent error payload |
| `updated_at_ms` | Time of the last failure |

A row exists only between a step's first failure and its final outcome (success or giving up), when it is deleted.

`steps` is a `WITHOUT ROWID` table, stored directly in primary-key order.

`messages` (schema v6): one row per message.

| Column | Meaning |
|---|---|
| `seq` | Primary key; the order in which messages are taken |
| `workflow_id`, `topic` | Who gets it |
| `payload`, `encoding` | Its content; empty once taken |
| `idempotency_key` | Unique per receiving run, else null |
| `sent_at_ms`, `taken_at_ms` | Wall-clock milliseconds |

Taking a message deletes its row, unless it has a key. Then the row stays
without its content, so that the key is still recognised.

`waits` (schema v6): one row per step that waits. `topic` or `target_id` (v7)
says for what; a row with neither is a sleep in a parallel branch. `deadline_ms` is fixed by the first call, so a replay doesn't
start the timeout again. The row goes when the step is finished. A step that said
"not yet" (G18, v13) has a row, too: `deadline_ms` is when it may be executed
again, `attempts` counts its executions and `since_ms` is its first "not yet".
Both are null for all other waits.

`queues` (schema v8): `name`, `max_running`, `rate_limit` and `rate_period_ms`;
an empty limit means none. Runs in a queue have five partial indexes of their
own (`workflows_queue_…`: not started, resumed, with a deadline, leased, and by
first start), so that a poll reads a few rows per queue, however many runs wait
in it. The indexes `workflows_free` and `workflows_waking` hold only runs
outside queues.

`belaydb_patches` (v10): one row per "yes" of `patched` (G15): `workflow_id`,
`branch`, `idx` (the position of the step that came next, not one of its own)
and `name`. `belaydb_reached` (v10) holds, per branch of a run that failed, how
far it had come: failing a run removes its waiting steps, and retrying it the
failed one, but `patched` must still know about them.

`belaydb_schedules` (v11): one row per schedule (G16). `next_at_ms` is the next
planned time and `computed_at_ms` when it was computed: if that lies in the
future, the clock was set back, and it is computed again.

**Deleting runs** (v9). Deleting a row of `workflows` deletes everything that
belongs to the run (`ON DELETE CASCADE`). Three indexes make it cheap to find
what may go: `belaydb_workflows_finished` (finished runs without a parent, by
their end), `belaydb_steps_child` (which runs have a run as their child) and
`belaydb_messages_by_run`.

**History of versions.** v2 added `step_failures`; v3 added `branch`; v4 moved
deadlines from a separate `timers` table to `workflows.wake_at_ms`, added
`recoveries`, and replaced one general index by the three above; v5 added
`steps.fingerprint`; v6 added `messages`, `waits` and `waiting`; v7 children;
v8 queues; v9 the three indexes for deleting runs; v10 `belaydb_patches` and
`belaydb_reached`; v11 `belaydb_schedules`; v12
`round` and the first input. 0.1.0 has v5, 0.2.0 has v9, 0.3.0 has v12. v13 added `waits.attempts` and
`waits.since_ms` (not released yet).
