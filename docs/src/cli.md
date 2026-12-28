# Command line

The `belaydb` command shows what the runs in a database are doing, cancels
them, and retries failed ones. It comes with the Python package (also as
`python -m belaydb`) and as the Rust crate `belaydb`. You can use it while
workers are running on the same file.

```console
$ belaydb list app.db
RUN       WORKFLOW  STATE     CREATED
broken-1  broken    failed    2026-12-21 21:19:05Z
report-1  report    running   2026-12-21 21:19:05Z  on f03b9596a9f95cc4636e0ba8c521d203
order-1   order     sleeping  2026-12-21 21:19:05Z  until 2026-12-21 21:19:55Z
```

| Command | What it does |
|---|---|
| `belaydb list DB` | Runs, newest first. `--state`, `--name` and `--limit` (default 50) narrow it |
| `belaydb show DB RUN` | One run: state, [round](long-running.md) from the second on, input, result, every finished step, steps that wait or will be retried, messages it has not taken, and [code changes](changing-code.md) it took |
| `belaydb stats DB` | Number of runs by workflow and state |
| `belaydb queues DB` | Queues: their limits, how many of their runs execute now, and how many have not started |
| `belaydb schedules DB` | [Schedules](schedules.md): workflow, cron expression, next planned time, and the last one that started a run |
| `belaydb unschedule DB NAME...` | Removes schedules. Runs that they started stay |
| `belaydb cancel DB RUN...` | Cancels runs that have not finished, and their unfinished children. A worker executing one stops at its next step |
| `belaydb retry DB RUN...` | Puts failed runs back in the queue |
| `belaydb retry DB --all` | The same for every run that is failed now; `--name` limits it to one workflow |
| `belaydb backup DB COPY` | Saves a complete [copy](backup.md) of the database; `--replace` exchanges an older copy |
| `belaydb prune DB --older-than 30d` | [Deletes](retention.md) completed and cancelled runs that finished longer ago; `--failed` failed ones, too; `--dry-run` only counts them |

Every command takes `--json`.

## States

| State | Meaning |
|---|---|
| `ready` | Waiting for a worker |
| `running` | A worker holds a valid lease on it |
| `sleeping` | Waiting for a deadline: a durable sleep, the delay before a retry, or the next try of a step that said "not yet" |
| `waiting` | Waiting for a message or for another run, possibly with a deadline |
| `completed`, `failed`, `cancelled` | Finished |

If a run stays `ready`, no worker that knows its workflow is running, or its
queue is full (`belaydb queues`). If a
worker dies, its runs show as `running` until their lease ends.

## Contents are hidden by default

Inputs, results and error messages can hold secrets, and terminal output tends
to end up in tickets and chats. `show` prints only their size, until you add
`--payloads`:

```console
$ belaydb show app.db order-1 --payloads
...
STEP  NAME    RESULT    TRIES  AT                    CONTENT
0     charge  retrying  1      2026-12-21 21:19:05Z  {"type": "ConnectionError", "message": "timed out", ...}
```

## Retrying

`retry` keeps the finished steps, so the run continues where it failed. The
step that failed runs again with a fresh retry budget. A run that failed because its
code had changed (`DivergenceError`) continues too, once the code matches its
history again. The run is executed when a worker picks it up; the command
itself runs nothing.

## Safety

- The command never creates a database. A mistyped path is an error.
- It never upgrades one either. After installing a new version of belaydb, it
  may refuse the file until your application has opened it once.
- Control characters in stored text are printed escaped, so stored data can't
  control your terminal.

## Exit codes

| Code | Meaning |
|---|---|
| 0 | Done |
| 1 | It could not be done, at least for one of the runs: unknown run, wrong state, unreadable database |
| 2 | The command line was wrong |
