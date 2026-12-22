# Deleting old runs

belaydb keeps every run, with its input, its result and all its steps, until
you say otherwise. So the file grows with every run. This page is about
deleting the ones you no longer need. It is not in 0.1.0.

## Three ways

**By the workers themselves.** Give the App a retention time. Its workers then
delete completed and cancelled runs that finished longer ago, when they start
and about once a minute:

```python
app = belaydb.App("app.db", retention=30 * 24 * 3600)      # seconds: 30 days
```

```js
const app = new App("app.db", { retentionMs: 30 * 24 * 3600 * 1000 });
```

**From your own code**, whenever you like. It returns the number of deleted runs:

```python
app.prune(older_than=30 * 24 * 3600)
app.prune(older_than=90 * 24 * 3600, failed=True)          # failed runs, too
```

```js
await app.prune({ olderThanMs: 30 * 24 * 3600 * 1000 });
```

**From the command line.** `--dry-run` only counts. The time needs a unit:
`d`, `h`, `m` or `s`.

```console
$ belaydb prune app.db --older-than 30d --dry-run
would delete 1204 runs
$ belaydb prune app.db --older-than 30d
deleted 1204 runs
```

**It can't be undone.** There is no default time: how long to keep data is your
decision.

## What is never deleted

- Runs that have not finished, however old.
- Failed runs, unless you ask for them (`failed`, `--failed`). They are the ones
  you may still want to look at and retry. The workers never delete them.
- Children without their parent, or a parent without its children. A family is
  deleted at once, and only when all of it is finished and old enough.
- A run whose result somebody may still ask for: another run waits for it, or
  has it as a child and has not finished, or has failed and could be retried.
- A run in a queue, for as long as its start counts for the queue's rate limit.

## Choose the time with care: IDs become free

Starting a workflow ID twice gives one run, for as long as that run is kept.
**After it is deleted, the same ID starts a new run**, and its steps get the
same idempotency keys as before.

If your IDs protect you from doing something twice (`invoice-2026-17`), keep
runs longer than any repetition can come late: a webhook that is delivered
again after three days needs more than three days of retention.

Age is measured with the computer's clock, from the end of the run. If the
clock is set forward by mistake, runs look older than they are and go too early.

## The file doesn't get smaller

SQLite marks the freed space and uses it for new data, so with a retention time
the file stops growing at some point. It does not shrink by itself. To give the
space back to the disk, stop all processes that use the file and run SQLite's
`VACUUM` on it, which writes the file anew and needs free space for a
second copy.

Runs are deleted in batches of 100 families or about 2,000 rows, so other work
waits only shortly. A single family is never split: one with a hundred thousand
steps is deleted in one go, and everything else waits for that.
