# Decisions: the backup command, a parking race, the job watcher

Index: [`DECISIONS.md`](../DECISIONS.md).

**D206. `belaydb backup DB TO`, made with `VACUUM INTO` (2026-12-22, replaces the script of D204).** The guide asked people to save a Python script, which was no help to TypeScript users, didn't sync the copy to disk, and overwrote whatever had the target's name. The command is `belaydb_storage::backup`, so both SDKs ship it.
- The copy is written under another name, checked, synced, then renamed, so a good older copy is never replaced by half a new one. Nobody can test the sync here; the rest is tested, with ten planted bugs.
- An existing target is refused. `--replace` allows only a belaydb database without a `-wal` or `-journal` next to it. That catches swapped arguments while the application runs, not after a clean stop. Rejected: comparing which of the two is newer, because pruning can make the live database look older.
- It doesn't go through `Store::open`: that refuses older schema versions, and a copy is wanted most just before an upgrade. It changes nothing in the source, not even its log.
- The check of the copy opens it read-write. SQLite's `integrity_check` leaves out CHECK constraints on a read-only connection; found because a planted bug was not caught.
- Rejected for now: `app.backup()` in the SDKs (nobody asked; the command works while workers run) and keeping several copies (a date in the name does it).

**D207. Python: before a run is parked, asyncio gets 50 rounds to show that something moves (2026-12-22, extends D151).** The release check of 0.2.0 failed once on Windows: a failed run stayed "pending". There were two windows in which D151's rule was wrong. When a task has ended, its parent runs only some rounds of the event loop later (one for each future in between), and until then every task seems to wait. And once the workflow function has returned, a branch that nobody awaited is alone and parks the run while its end is being stored. Beside a sleep the run went on when the sleep was over; beside a `recv` without a timeout, perhaps never.
- Now the rule must hold for 50 rounds without any task ending, starting or beginning to wait, and a finished workflow counts as busy.
- Rejected: looking at asyncio's private `_ready` queue, which would be exact but can change with any Python version; waiting for some milliseconds, which proves nothing on a slow machine.
- The limit is a wait nested in more than about 50 futures. TypeScript has neither window: it looks from `setImmediate`, after everything that was ready has run, and its `drain` waits for open operations.
- 0.2.0 was held back for this, although a new round of checks means waiting for GitHub's Macs again: a published version can't be replaced.

**D208. A tool we use ourselves: `job_watcher.py` (2026-12-22, owner's choice).** It watches the GitHub jobs of a commit for days, restarts those that never got a machine, and notifies. It lives in `sdk/python/examples`, as a single file, and is tested like the others: killed at each of its calls to GitHub.
- It never pushes, tags or publishes. A job that had a machine and was cancelled was stopped by a person, and is reported, not restarted.
- Waiting is one step that raises "still running" and is retried every minute, for three days. A loop of `look` and `sleep` would save about 8,600 steps in that time and read all of them again on each resume.
- **What this showed about belaydb:** nothing in the guide said so, and the loop is what everybody writes first. The guide now has a section. Open: a way to go on in a fresh run with a short history (Temporal calls it "continue as new"), and a step's own way to say "not yet" that isn't an error in the log.
- Rejected: its own repository (one more thing to release), and starting it with Windows by itself, which is the owner's setting to change.

**D209. The job watcher: who cancelled, and who has to approve (2026-12-23).** Two gaps from its first real use, and a third bug found while fixing them.
- **Cancelled by a person:** the run's own conclusion tells. With dropped jobs GitHub ends the run as `failure`; when somebody cancels it, as `cancelled`. Checked on 9 finished attempts of our own runs, 5 of them cancelled by hand. The watcher now reports such a run and never restarts it, even if GitHub had dropped one of its jobs before. A cancelled run counts last, once all others are over: the rehearsal of 0.2.0 was cancelled while the real release, on the same commit, still had to be approved.
- Rejected: telling them apart by time, as `PROGRESS.md` suggested (GitHub drops jobs after about 15 minutes). One of our runs was cancelled by hand after 24 minutes, so that rule would have restarted it. Also rejected: reading the job's annotation ("The run was canceled by ..."), which is text for people and one more request per job.
- **Waiting for approval:** a job then has the status `waiting`, and `pending_deployments` names the environments. The watcher notifies once per attempt and environment, with the link, and goes on watching. An environment without reviewers is only a timer and is not reported. It never approves anything itself.
- **A run without jobs** (GitHub could not start it, for example because the workflow file is broken) counted as green. It is now reported as failed.
- Not shown: the approval message against the live GitHub. The tests imitate the answers that GitHub gave during the release of 0.2.0; the next release will show it.

**D210. The packages for Apple chips are built on Intel Macs (2026-12-24).** GitHub has too few Apple-chip Macs: the checks of one small change took almost four hours and 19 restarts (`37c11be`, 2026-12-23). A job with an Apple chip that has to wait for another one waits twice.
- In `release.yml` the wheel and the Node module for Apple chips are now built on `macos-15-intel`, in `python-one-os.yml` the wheel. The first builds got a machine at once and took under three minutes. The wheel keeps its name and oldest system (`macosx_11_0_arm64`).
- **All tests still run on an Apple chip**, on the very files that were built, so a bad cross-compiled file can't be published. Checked in a rehearsal before the merge ([run 51461550357](https://github.com/rimRasen/belaydb/actions/runs/51461550357)): both Python and both Node test jobs pass on Apple-chip Macs. Jobs that need an Apple chip: 5 in a release (7 before), 3 in the checks of a commit (4 before), and none of them waits for another one any more.
- The wait doesn't disappear. Not shown: how much shorter it gets; that depends on GitHub's machines that day.
- Rejected: dropping those tests or running them only at night (a release would then contain a package that nobody tried that day); building on Linux (needs Apple's SDK and another linker); renting Macs (money).
