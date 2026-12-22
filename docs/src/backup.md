# Backups

belaydb protects you from crashes and power cuts. It can't protect you from a
broken disk, a deleted file or a lost machine: everything is in one file. For
that you need a copy somewhere else.

**Never copy `app.db` while something uses it.** The newest data is in a second
file, `app.db-wal`, until SQLite moves it over. In a test, a plain copy lacked
57 of 578 finished runs, and SQLite's integrity check still said "ok".

There are two ways that work. Both can run while your workers do.

| | A copy now and then | Litestream |
|---|---|---|
| What you lose with the machine | Everything since the last copy | In our tests up to the last 2.3 seconds |
| What you need | One command and a timer | Another program that always runs |
| Good for | Small jobs, a copy before an upgrade | Anything you would miss |

## A copy now and then

```
belaydb backup app.db copy.db
```

This writes a complete copy, also while your workers run. With TypeScript, put
`npx` in front.

`copy.db` appears only when the copy is complete, has passed SQLite's own check
and is on the disk. If something goes wrong before that, an older `copy.db`
stays as it was. A killed backup leaves a file such as `copy.db.unfinished-1`,
which you can delete.

**An existing file is not overwritten.** To keep several copies, put the date in
the name. To always keep only the newest one, add `--replace`:

```
belaydb backup app.db copy.db --replace
```

Mind the order: first the database, then the copy. If you swap them while your
application runs, belaydb notices and refuses. With `--replace` and a stopped
application it can't tell, and your database would be replaced by the old copy.

Run it from a timer, such as cron or the Windows Task Scheduler, and have it tell
you when the exit code isn't 0. Then copy the result to another machine: a copy on
the same disk is lost with the disk. The copy holds the same secrets as the
database; on Linux and macOS only its owner can read it.

Before you upgrade belaydb, make a copy as well. The command also copies databases
of older versions, and doesn't upgrade them.

## Litestream

[Litestream](https://litestream.io) watches the database and sends every change
to another place, such as S3 or another disk, about once a second:

```
litestream replicate /srv/app/app.db s3://my-bucket/app
```

belaydb needs no settings for it. Litestream officially supports Linux and
macOS, not Windows.

**Its copy is always a little behind.** belaydb confirms a step when it is on
your disk, not when it is in the copy. If the machine is lost, the newest
confirmed steps are lost with it. We killed both programs at the same moment:
each time only the newest runs were missing, from at most the last 2.3
seconds. That is a measurement, not a promise: with a slow
network it is more.

**To lose nothing when you move to another machine,** stop your application
first and then Litestream with a normal signal (`SIGTERM`, as `systemctl stop`
sends it). It then sends the rest before it ends. Check its log for errors.

Each database needs a place of its own. Two Litestreams that write to the same
place can make the copy useless.

## Restoring

1. **Stop everything that uses the database,** also on the old machine if it is
   still alive.
2. **Move the old files away, all of them:** `app.db`, `app.db-wal`,
   `app.db-shm`, and the folder `.app.db-litestream`. A restored `app.db` next
   to an old `app.db-wal` was unreadable in our test ("database disk image is
   malformed").
3. **Put the copy in place:** copy `copy.db` to `app.db`, or run
   `litestream restore -o /srv/app/app.db s3://my-bucket/app`.
4. **Look at it:** `belaydb stats app.db`.
5. **Start your application,** and Litestream again. It can go on with the same
   place.

Try this once before you need it.

## What a restore means for your workflows

The database goes back in time. The world outside doesn't.

- **Steps that ran after the copy run again.** A customer could be charged
  twice. The protection is the same as for a crash: pass
  `belaydb.idempotency_key()` to the service you call. The key is made of the
  run's ID and the step's position, so it is the same as before, and the service
  recognizes the call.
- **Runs that were started after the copy are unknown.** Whoever started them
  must do it again, with the same `workflow_id`. With a random ID the keys are
  new, and nothing can recognize a repeated call. So give runs an ID that comes
  from your data, such as the order number.
- **Messages sent after the copy are gone,** and so is every cancellation.
- **Runs that were in progress** continue when their lease has expired, after 30
  seconds by default.
- **[Schedules](schedules.md)** start one run for the latest planned time they
  missed. If that run had already happened, it happens again, with the same ID.
- **Never use the old and the restored database at the same time.** Both would
  do the same work.

## What was tested

The command is tested in our test suite, on every change. The Litestream
numbers come from `scripts/check_litestream.py` with version 0.5.21 on Linux and
a copy in a local folder. Not tested: S3 and other network storage, macOS, and
restoring to a chosen point in time.
