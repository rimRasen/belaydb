# Decisions: going on in a fresh run

**D211. `continue_as_new`: a run starts over in place (2026-12-24, owner's go-ahead).** Every resume reads the whole history, so a workflow that loops for months gets slower and slower (found with `job_watcher.py`, D208). Now it can end its round and begin the next one with new arguments and an empty history.

*How it works*
- **Same run, same ID, same row.** One transaction deletes the steps, retry counters, waits and `patched` marks, stores the new input and adds 1 to `round` (the first is 1). So there can't be two runs, or none, whatever crashes. This is the new guarantee G17.
- Handles, `result()`, a waiting parent, the queue and unfinished children keep working, because the ID stays. Unread messages stay too. Cancelling still reaches children of earlier rounds.
- The run is claimable again at once. Its fencing number (`attempt`) goes on counting, so an old worker stays locked out. `recoveries` starts at 0.
- **The round is part of idempotency keys and of the default child IDs**, from the second round on (`4:run1:r2:0`, `run1/r2-0`). Otherwise step 0 of round 2 would have the key of step 0 of round 1, and a payment service would ignore the second payment. In the first round nothing changes, so runs from older versions keep their keys.
- **Starting the same ID again** compares with the input of the *first* round (columns `first_input`, `first_input_encoding`). Otherwise `start` with the original arguments would suddenly be a conflict (G2).
- **A lookup needs the lease.** A stale worker of an earlier round could otherwise look up "step 0" by run ID and get the result of a later round (G10). So the engine's `lookup_step`, `find_step` and `recorded_from` take a `RunRef`: with a lease they check the round and answer `LeaseLost`; with an ID, as the command line does, they read the present round.
- Schema v12: `round`, `first_input`, `first_input_encoding`.

*In the SDKs*
- Python: `belaydb.continue_as_new(*args, **kwargs)`; TypeScript: `await continueAsNew(...args)`. The call never returns: like a suspension, it can't be swallowed by `except Exception`.
- Allowed only in the workflow itself, not in a step, and only while no parallel branch has work open; otherwise that work would write into a round that is over. A wrong call raises an error, which fails the run visibly.
- `job_watcher.py` does *not* use it: it waits in one retried step and restarts at most 50 times, so its history stays short, and it must run on the published 0.2.0. The example in the guide is run by a test instead.

*Rejected*
- **A new run with a new ID**, linked to the old one: every handle, waiting parent, message sender and queue limit would have to follow the chain, and "two runs or none" would become possible bugs.
- **A return value** (`return ContinueAsNew(...)`): forgetting the `return`, or calling it in a helper, would silently end the workflow.
- **Doing it automatically** after N steps: only the workflow knows what it still needs.
- **Keeping the old history**: it would grow without end, which is the problem to solve. `belaydb show` prints the round.

**D212. 0.3.0 is released with an upgrade test for every published version (2026-12-24, owner's word for the release).** Until now only a file of 0.1.0 was tested. `v0.2.0.sqlite3`, written by the package on PyPI with one process killed, covers what 0.2.0 added: messages, children, queues, transaction steps, waits in branches, and the idempotency key of a step that had failed. A run of 0.2.0 also goes on into fresh rounds. Each release adds such a file for the version before it. The nightly tests run on the release commit before the tag, because they have not seen its code yet. Rejected: making the old file by hand with SQL, which would only show what we believe 0.2.0 writes.

**D213. Opening a database that is up to date only reads (2026-12-24).** `migrate` took the write lock at every start, also when there was nothing to migrate. On a slow Windows machine of GitHub a restarted worker waited longer than the 5 seconds of the busy timeout, because SQLite's lock isn't fair: whoever asks at the right moment gets it. Now the version is read first, and the lock is taken only for a new or older file. The version can't go down, so the answer can't become wrong. 0.2.0 has the same problem. Rejected: a longer timeout, which only makes it rarer; repeating in the SDKs, which leaves the cause. Two TypeScript tests were also too tight for that machine (a lease of 300 ms) or hung instead of failing.

**D214. Power cuts while opening are tried one by one, not at random (2026-12-28).** Closes the gap "crash during open" of D77. Opening is a fixed sequence of a few hundred writes, and the interesting points (between the journal, the switch to WAL, the migration's commit and the checkpoint) are narrow. A random cut nearly never hits them. LazyFS can kill itself at the nth write or fsync of a file, so the test counts the calls in one undisturbed run and then cuts at each. The program under test (`first-open`) has one thread and no timers, so that the count is the same every time. Each cut gets a LazyFS of its own, mounted by the test; the existing test and its long-lived LazyFS stay as they are. What is checked: with plain SQLite on a copy, that the upgrade is there completely or not at all, before belaydb's own recovery can hide anything; then, through belaydb, that the result equals an undisturbed upgrade. The old files are the ones that 0.1.0 and 0.2.0 wrote (D212).
- *A LazyFS quirk:* it turns a write that begins after the end of a file into two nested ones and counts both, so some positions can never be hit. The first version of the test took such a gap for the end and stopped after one write to the log. It was noticed because the test demands cuts on both sides of the upgrade. Now all positions are tried, and too few hits are an error.
- *Rejected:* killing at random moments with a short delay, as in `crash_loop.rs`; a fault-injecting SQLite file layer (needs `unsafe`, D73).

**D215. Torn writes: every write while opening, random ones during work (2026-12-28).** `torn-op` and `torn-seq` of LazyFS, configured at mount time, because its FIFO accepts them only for the next write. Halves and every other quarter, and four patterns of surviving writes. During work the torn write is chosen by a seed, mostly in the log. The test fails if LazyFS did not confirm that a torn piece reached the disk, or if one of the two files was never torn.
- *The negative control* takes away the log after a torn write to the database file: that is what an engine would do that empties its log before the database is fsynced. The same checks must then find damage. SQLite's checksums in the log can't be turned off, so there is no such control for tears in the log itself; there `synchronous=OFF`, planted by hand, was caught.
- *Rejected:* `synchronous=NORMAL` as the control here. It loses the last calls also without a tear, so it would not show that tears are seen.

**D216. No change to the open path (2026-12-28).** The tests found no bug. LazyFS creates and deletes files at once, so the entry of a new file in its folder stays untested. That is said in the report instead of being claimed.
