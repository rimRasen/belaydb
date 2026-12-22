# belaydb Python API: Schedules

Part of the contract in [`API.md`](../API.md); section numbers are global. The
guide is [`docs/src/schedules.md`](../../../docs/src/schedules.md).

## 19. Schedules

### `app.schedule(name, cron, workflow_fn, /, *args, timezone="UTC", queue=None, max_delay=None, **kwargs) -> None`

Creates the schedule `name` in the database or replaces it (G16). Workers then
start `workflow_fn(*args, **kwargs)` at the planned times.

- `cron`: five fields, minute, hour, day of month (1 to 31), month (1 to 12 or
  names), day of week (0 to 7 or names, 0 and 7 are Sunday). Each is a list of
  `*`, `a`, `a-b`, `*/n`, `a-b/n`. If both day fields don't start with `*`, one
  of them is enough; else both must match.
- `timezone`: IANA name. If the hour field starts with `*`, times in a skipped
  hour don't exist and those in a repeated hour come twice. Otherwise a skipped
  time is planned later by the length of the gap, and a repeated one only the
  first time.
- The run's ID is `name@time`, the planned time in UTC like
  `2026-12-28T07:00:00Z`.
- Of several planned times that passed since a worker last looked, only the
  latest gets a run. If that is more than `max_delay` seconds ago, none does.
- Defining it again with the same `cron` and `timezone` keeps a planned time
  that is due. Otherwise the first time is the next one after now.
- `ValueError`: a wrong cron expression, one without any day (February 30), an
  unknown time zone or queue, a wrong name (rules as in section 3; name and time
  together at most 255 bytes), `max_delay` not above 0. `TypeError`: other types,
  or a function that is no workflow.

### `app.unschedule(name) -> bool`

Deletes it; `False` if there is none. Its runs stay.

### `app.schedules() -> list[ScheduleInfo]`

All schedules, by name. `belaydb.ScheduleInfo` is a named tuple: `name`,
`workflow`, `cron`, `timezone`, `queue`, `max_delay` (seconds or `None`),
`next_at` (`datetime` in UTC; in the past if it is due and no worker has looked
yet), `last_at` (the planned time of the last run it started, or `None`).

In workflow code all three raise `RuntimeError`.
