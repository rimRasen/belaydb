# belaydb

Durable execution that runs inside your app, on a single SQLite file.

Write a workflow as an ordinary Python function made of steps. The result of every finished step is saved. If the process crashes, the machine restarts or the power fails, the workflow continues where it stopped. There is no server to run.

## Try it: kill it and start it again

```sh
pip install belaydb
```

Save this as `quickstart.py`:

```python
import threading
import time

import belaydb

# lease_seconds: how long a run stays reserved for a worker that has vanished.
app = belaydb.App("quickstart.db", lease_seconds=2)


@app.step()
def slow_square(n: int) -> int:
    print(f"computing {n} * {n} ...", flush=True)
    time.sleep(1)
    return n * n


@app.workflow()
def sum_of_squares() -> int:
    total = 0
    for n in range(1, 9):
        total += slow_square(n)
    return total


# The same workflow_id again means the same run, not a second one.
run = app.start(sum_of_squares, workflow_id="squares-1")
threading.Thread(target=app.run_worker, daemon=True).start()
print("result:", run.result())
```

Run it with `python quickstart.py`, and kill it after a few lines: `kill -9`, the task manager, or just Ctrl+C. Then run it again:

```text
$ python quickstart.py
computing 1 * 1 ...
computing 2 * 2 ...
computing 3 * 3 ...
computing 4 * 4 ...
Killed
$ python quickstart.py
computing 4 * 4 ...
computing 5 * 5 ...
computing 6 * 6 ...
computing 7 * 7 ...
computing 8 * 8 ...
result: 204
```

Steps 1 to 3 had finished, so their results came from `quickstart.db`. Step 4 was interrupted, so it ran again. That is the rule everywhere: a **finished** step does not run again, an **interrupted** one may. For steps that act on the outside world, such as charging a card, `belaydb.idempotency_key()` gives a key that stays the same across those repeats, so that the other side can ignore duplicates.

## What is in it

- Retries with backoff, durable sleeps that survive restarts, cancellation, `async` workflows with parallel branches, several worker processes on one file.
- [Messages between runs, child workflows, and queues](https://github.com/rimRasen/belaydb/blob/main/docs/src/messaging.md) that limit how many run at once or per minute.
- [Steps that write to your own tables](https://github.com/rimRasen/belaydb/blob/main/docs/src/transactions.md) in the same file, exactly once.
- [Schedules](https://github.com/rimRasen/belaydb/blob/main/docs/src/schedules.md) that start workflows by the calendar, [changing workflow code](https://github.com/rimRasen/belaydb/blob/main/docs/src/changing-code.md) while runs are unfinished, and [workflows that run for months](https://github.com/rimRasen/belaydb/blob/main/docs/src/long-running.md).
- [Backups](https://github.com/rimRasen/belaydb/blob/main/docs/src/backup.md) while workers run.
- A `belaydb` command to list, inspect, cancel, retry and [delete](https://github.com/rimRasen/belaydb/blob/main/docs/src/retention.md) runs; [traces and metrics](https://github.com/rimRasen/belaydb/blob/main/docs/src/telemetry.md) through your own OpenTelemetry.
- Written [guarantees](https://github.com/rimRasen/belaydb/blob/main/spec/guarantees.md), and a [correctness report](https://github.com/rimRasen/belaydb/blob/main/docs/src/correctness.md) that shows how each one is tested, including simulated power cuts, and what is **not** covered.

## When not to use it

- **More than one machine.** One SQLite file means one machine, and never a network drive.
- **You want to open the same file with Python's `sqlite3` in the same process.** That can lose data. On Linux, reading did no harm in our tests, apart from rare losses under extreme load, but writing is not protected. On macOS belaydb can only notice the damage and stop. Use `app.query()` instead; [details](https://github.com/rimRasen/belaydb/blob/main/docs/src/python.md#durability-settings).
- **You want something proven in production.** It is well tested, but young. The API may still change before 1.0.

The [comparison](https://github.com/rimRasen/belaydb/blob/main/docs/src/comparison.md) says when another engine fits better.

## Documentation

- [Python guide](https://github.com/rimRasen/belaydb/blob/main/docs/src/python.md) and the full [API contract](https://github.com/rimRasen/belaydb/blob/main/sdk/python/API.md)
- [Command line](https://github.com/rimRasen/belaydb/blob/main/docs/src/cli.md)
- [Concepts](https://github.com/rimRasen/belaydb/blob/main/docs/src/concepts.md), explained from the start
- [Roadmap](https://github.com/rimRasen/belaydb/blob/main/docs/src/roadmap.md) and [changes](https://github.com/rimRasen/belaydb/blob/main/CHANGELOG.md)

The engine is written in Rust and can be used directly through the crate `belaydb-core`. A [TypeScript SDK](https://github.com/rimRasen/belaydb/blob/main/docs/src/typescript.md) is built, but not on npm yet. To work on the project, see [CONTRIBUTING.md](https://github.com/rimRasen/belaydb/blob/main/CONTRIBUTING.md).

## Licence

Dual-licensed under either of [MIT](https://github.com/rimRasen/belaydb/blob/main/LICENSE-MIT) or [Apache-2.0](https://github.com/rimRasen/belaydb/blob/main/LICENSE-APACHE), at your option.
