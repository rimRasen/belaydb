# Decisions D197 onward: changing code under running workflows (M12)

Index and rules: [`DECISIONS.md`](../DECISIONS.md).

**D197. `belaydb.patched("name")` tells old and new runs apart.** Changing the steps of a workflow makes unfinished runs diverge (G10). With

```python
if belaydb.patched("new-tax-api"):
    tax = tax_v2(order)
else:
    tax = tax_v1(order)
```

runs that already went past this point with the old code take the `else` branch, all others the new one. Each run always gets the same answer at the same place. When no old run is left, the `if` and the old code are deleted.
- *What counts as "already past":* anything stored in this branch at the current step index or later (a checkpoint, a failed attempt that waits for its retry, a sleep, a wait), or anything stored in a child branch created from here on. Without the second part, an old run that began with parallel branches would look new. So the engine needs the next step index **and** the next child number.
- *Only "yes" is stored*, in the same transaction as the check, under the run's lease. "No" follows from the history (with D198).
- *Its own table, not a marker in the history.* A marker takes a step index and moves every later step by one. The idempotency key is made from the index (G4). If the process died inside `charge` before its result was saved, and the new code then calls `charge` after a marker, the key would be another one and the customer would pay twice. With a table nothing moves. It also makes the clean-up simple: deleting the `if` needs no intermediate version, as it does with markers.
- *Per place, not per run.* The answer belongs to (branch, step index, name). In a loop, a run can answer "no" for the first rounds and "yes" for later ones. Whoever wants one answer for the whole run calls it once at the top and keeps the variable. This must be in the guide.
- Rejected: a version number per workflow, with workers that keep old code (needs two deployments side by side); marking runs with a hash of the code (any comment would count as a change); continuing silently with a changed history.

*Tests to write first:* old run with a step after the point; with a failed attempt, a sleep, a `recv` at the point; with only child branches; nested branches; a run that ended exactly before the point; the same answer after a kill; the key of the next step unchanged by `patched`; two workers (lease lost); upgrade of a v9 file; prune removes the rows. Both SDKs.

**D198. A failed run remembers how far it had come.** D197 first said that history only grows. That is wrong: failing a run deletes its waiting attempts and waits, and `retry_failed` deletes the failed steps. An old run whose payment step had failed could have answered "yes" after a retry, and paid again with the new service. Both places now write the furthest position per branch to `belaydb_reached`. A random test with failures and retries found it at once on the first version.
- *Consequence:* a retried run keeps the old code at the step that failed. To repair it, change the code inside the step.
- *Not covered:* a step that was running when the process died, with nothing stored. Knowing that would take a write before every step. The key helps: it holds only run and position, so the first step of the new code gets the same key.
- Rejected: letting retried runs take the new code (convenient, but G4 would lose its point); keeping the deleted rows with a flag (every query on `steps` would have to skip them).

**D199. `patched` is promised as G15, and `patched_async` returns an object that refuses `if` without `await`.** A plain coroutine is true in a condition, so a forgotten `await` would send every old run into the new code. TypeScript's compiler reports the same mistake (TS2801); plain JavaScript can't.

**D200. Schedules live in the database, and `claim` starts the due runs.** `app.schedule(name, cron, workflow, …)` stores a row with the next planned time. Each `claim` first looks for due rows and, in the same transaction, creates the run and moves the row to the next time. So a planned time can't be started twice or be lost between two steps, however many workers there are; the run is claimable at once; and the workers of the SDKs need no change (`next_wake_at` knows the next time).
- The run's ID is `<schedule>@<planned time in UTC>`, such as `report@2026-12-28T07:00:00Z`. It tells the workflow which time it is for, and G2 stops a second run if the clock is set back.
- *Clock set back:* the row remembers when its next time was computed. If that lies in the future, it is computed again. Otherwise one wrong clock reading of 2030 would silence a schedule for years.
- *Defining it again* (at every start of the application) keeps the next time, unless cron expression or time zone changed. Otherwise a restart after 8:00 would lose the 8:00 run.
- *Removing the call from the code does not remove the schedule.* The database can't tell this from an application that isn't running. `app.unschedule`, `belaydb unschedule`.
- Rejected: a scheduler thread in each SDK (twice the code, and a lost or doubled run at each crash); a permanent workflow that sleeps and starts children (its history grows without end, and changing the plan would diverge).

**D201. Missed times: one run for the latest, or none if later than `max_delay`.** After a night off, a job for every minute must not start 600 runs. The earlier times are dropped, also if all workers were busy. Rejected: a run for every missed time (a flood, and the workflow can do all missing work in one run); skipping by default (a nightly job on a laptop would never run).

**D202. Time zones and clock changes.** Times are wall-clock times in a named zone, "UTC" by default; never the computer's own zone, because that changes results when the file moves to another machine.
- *If the hour field starts with `*`,* the schedule follows real time: it runs in both passes of a repeated hour and has nothing to do in a skipped one. Otherwise each planned time runs once a day: a skipped 02:30 runs at 03:30, a repeated one in the first pass. This is the idea of Vixie cron, reduced to one rule.
- *Day of month and day of week:* if both are restricted, one of them is enough, as in every cron.
- Zone data: the crate `jiff` with its bundled copy of the IANA database, no system files. The core may not read files (determinism), Windows has none, and the same file must give the same times everywhere. Price: 0.2 MB of zone data, and new rules of governments arrive only with a new release of belaydb.
- Rejected: `chrono-tz` (heavier build, and its handling of gaps would be our work); seconds as a sixth field; `@daily` and friends (one more spelling for the same thing).

**D203. The worker's event loop is silent about belaydb's own stop signals.** The release check of 0.2.0 failed once on Windows: a parallel branch whose worker had lost the run ended with our internal exception, nobody awaited that task, and asyncio logged "Task exception was never retrieved" at the next garbage collection, in the middle of another test. Users would see the same false alarm. The loop now has an exception handler that leaves out exactly these signals (also inside a `TaskGroup`'s group) and passes everything else to asyncio's own. This went into 0.2.0, so the release commit is `4752824` instead of `e5d6dfc`. Rejected: running the job again until it is green (hides the defect); a callback on every task that reads its exception (would also silence errors of the user's code).

**D204. Backups: a guide with a tested script and Litestream, no backup of our own.** SQLite's `VACUUM INTO` in a process of its own, and Litestream for a continuous copy. What the guide claims was tried with Litestream 0.5.21 on Linux (`scripts/check_litestream.py`): machine lost, restored, continued on the same replica, lost again. The newest up to 2.3 seconds were missing, never a run in the middle, and nothing after an orderly stop. Our own truncation of the log at 64 MB and Litestream's checkpoints don't disturb each other.
- The script is tested from the text of the guide (`test_backup.py`), so the two can't drift apart. The Litestream check stays manual: CI should not download a foreign binary for it.
- Rejected for now: a command `belaydb backup` (worth having, above all for TypeScript users without Python; noted in PROGRESS.md); replication built into belaydb (a project of its own, and Litestream does it well); waiting for the replica before a step is confirmed (Litestream has no synchronous mode).

**D205. Correctness report v1: one table first, details behind it.** `docs/src/correctness.md` now has a row per guarantee with the strongest evidence and what is not shown, then amounts, bugs (those in published versions first), and what nothing covers. The old text went unchanged into three detail pages. `test_correctness_report.py` checks that every guarantee in the spec has a row and that the tests it names exist, so a renamed test or a new guarantee can't leave the report behind.
- Comparing the promises with the tests showed two that rested on little: G2 was never tested as a race, and no real process had been killed during a sleep (G8) with the wake-up times checked. Both have tests now.
- The report says that nobody outside has reviewed the code, and names the serious bugs that the tests missed. Rejected: leaving that out. A report that only praises is worth nothing to the reader it is meant for.
- Python's own SQLite (3.50.4) can fail with `SQLITE_IOERR_TRUNCATE` on Windows when it opens the file some ms after a process was killed, because the dead process still has the `-shm` file mapped. The SQLite that belaydb bundles (3.55.0) handles that; checked with a mapping held on purpose.
- The nightly runs now include the random tests of G15 (50,000 programs) and G16 (3,000 schedules), about two and three minutes on this machine. The seed block comes from the run number, as for the simulator.
