# Starting workflows on a schedule

*Not released yet: planned for 0.3.*

A schedule starts a workflow by the calendar, such as every Monday at 8:00:

```python
@app.workflow()
def weekly_report(team: str) -> None:
    ...

app.schedule("weekly", "0 8 * * MON", weekly_report, "sales", timezone="Europe/Berlin")
app.run_worker()
```

In TypeScript:

```ts
await app.schedule("weekly", "0 8 * * MON", weeklyReport, ["sales"], {
  timezone: "Europe/Berlin",
});
```

There is no extra process. The schedule is stored in the database, and any
worker that looks for work starts the runs that are due. However many workers
there are, a planned time gets one run, also if one of them is killed at that
moment (guarantee [G16](guarantees.md)).

The run's ID is the schedule's name and the planned time in UTC:
`weekly@2026-12-28T07:00:00Z`. In the workflow, `belaydb.current_workflow_id()`
returns it. Use that time instead of "now" if the run needs a date, because it
may start late.

## The five fields

| Field | Values |
|---|---|
| Minute | 0 to 59 |
| Hour | 0 to 23 |
| Day of month | 1 to 31 |
| Month | 1 to 12, or `JAN` to `DEC` |
| Day of week | 0 to 7, or `SUN` to `SAT`; 0 and 7 are Sunday |

`*` is every value, `1-5` a range, `1,3,5` a list, `*/15` and `8-18/2` steps.
Examples: `*/15 * * * *` is every quarter of an hour, `30 6 1 * *` is 6:30 on
the first of each month.

If day of month **and** day of week are restricted, one of them is enough, as in
every cron: `0 0 13 * FRI` is every 13th and every Friday.

Not supported: seconds, `@daily` and the like, `L`, `W`, `#`.

## If no worker was running

A night off must not start 600 runs of a job for every minute. So after a
pause, a schedule starts **one run, for the latest planned time** it missed. The
earlier ones are dropped. If the work must cover every period, let the workflow
look up what is missing.

If a late run is useless, say how late it may be: with `max_delay=600` (seconds;
`maxDelayMs` in TypeScript) a planned time is left out if it could not be
started within ten minutes.

## If the last run is still going

The next one starts anyway. To prevent that, use a queue that runs one at a
time:

```python
app.queue("reports", max_running=1)
app.schedule("weekly", "0 8 * * MON", weekly_report, "sales", queue="reports")
```

Runs then wait for one another. None is dropped.

## Changing and removing a schedule

Call `app.schedule` at every start of your program. The same name replaces the
old definition; a planned time that is due stays due, unless you changed the
cron expression or the time zone.

**Deleting the call from your code doesn't end the schedule.** It is in the
database, and belaydb can't tell a deleted line from a program that isn't
running. Remove it with `app.unschedule("weekly")` or on the
[command line](cli.md):

```
belaydb schedules app.db
belaydb unschedule app.db weekly
```

Runs that it started stay.

## Time zones and clock changes

Times are those of the clocks in `timezone`, an
[IANA name](https://en.wikipedia.org/wiki/List_of_tz_database_time_zones) such
as `Europe/Berlin`. The default is `UTC`, never the computer's own zone.

Twice a year, many zones skip an hour or have one twice. What happens then
depends on the hour field:

- **It starts with `*`** (`*/30 * * * *`): the schedule follows real time. Every
  half hour stays every half hour.
- **Otherwise** (`30 2 * * *`): each planned time has one run a day. If 2:30 is
  skipped, it runs at 3:30; if 2:30 comes twice, the first time.

The rules for the zones are part of belaydb, so they are the same on every
machine. If a government changes them, you need a newer version of belaydb.
