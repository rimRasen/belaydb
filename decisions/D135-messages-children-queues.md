# Decisions D135 onward: messages, child workflows, queues (M8, 2026-12-22)

Index and rules: [`DECISIONS.md`](../DECISIONS.md).

**D135. Three migrations, one per feature: v6 messages, v7 child workflows, v8 queues.** Each feature is committed when its tests pass, and a migration on `main` is never edited. Rejected: one migration for all (the parts could only land together).

## Messages (G9, schema v6)

**D136. A message goes to one run, under a topic, and a `recv` takes the oldest one.** `send` fails if the run doesn't exist or has finished: storing it would look like success for something nobody can ever read. A repeated idempotency key is checked first, so repeating a `send` that worked reports "duplicate" even after the run has finished. Keys are per destination run. Rejected: mailboxes for runs that don't exist yet (a typo in an ID would be silent).

**D137. Taking a message and recording the `recv` step are one transaction.** The step holds the content; the message row stays, emptied, so that its key still catches repeats. Inside a workflow, `send` is a step whose checkpoint commits together with the message, so a crash can't send it twice. If the destination is missing or finished, that result is recorded, so a replay sees the same thing.

**D138. `recv` doesn't suspend; `park` does.** `recv` returns the message, a timeout, or "waiting", and in the last case stores the wait (with the deadline fixed at the first call) but keeps the lease. The SDK calls `park` when no branch can go on. In one transaction `park` looks again for anything that arrived in between, and only suspends if there is nothing; `send` wakes the run in the transaction that stores the message. So no wake-up can get lost between looking and suspending. Rejected: suspending inside `recv` as `sleep` does. A wait can last forever, and a parallel branch that was about to send the request being answered would be stopped with it: the run would wait for ever.

**D139. A run suspended by `sleep` or a retry delay is never woken by a message.** Their checkpoint says "over" from the start, so an early wake-up would cut the sleep short (G8). Column `waiting` is 1 only after `park`, and only such runs are woken. The message is found when the run wakes.

**D140. A message that is there wins over a deadline that has passed.** Otherwise a message sent in time could be reported as a timeout just because no worker was running.

## Child workflows (G13, schema v7)

**D141. Starting a child is a step whose checkpoint commits together with the child run.** So there is exactly one child per call, whatever crashes. Its ID is the parent's ID plus the step position unless the caller gives one. If that ID exists already, the same rule as for `start` applies: same workflow and input attaches to it, anything else is an error (recorded).

**D142. Waiting for a run's result uses the same wait as `recv`.** Finishing a run (complete, fail, cancel, given up) wakes its waiters in the same transaction. A failed or cancelled child is recorded as an *error* of the waiting step, so retrying the parent waits for the child again.

**D143. Cancelling a run cancels its unfinished children, and theirs, in the same transaction. Failing or completing doesn't.** A cancel means "stop this work". A completed parent may have started children on purpose to go on alone, and a failed one can be retried and still needs them.

## Queues (G12, schema v8)

**D144. A queue's limits are stored in the database and enforced inside `claim`.** All workers of all processes share them. Declaring a queue again replaces its limits. Rejected: limits per worker (two processes would double them).

**D145. The concurrency limit counts runs that hold a lease, expired ones included.** A run that sleeps or waits gives its slot back, so a parent waiting for children in the same queue can't block them. A run left behind by a vanished worker keeps its slot until it is taken over; its worker may still be busy.

**D146. The rate limit counts first starts in a sliding window** (at most N runs of the queue claimed for the first time within any period P). Resuming a run isn't a new start. A clock that jumps back can only delay starts.

**D147. Not in M8:** events (values published by a run), priorities, workers bound to one queue. None is needed for G9, G12 or G13.

**D148. One new simulator for all of M8, with an exact reference, instead of extending the model test and the old simulator.** The risky bugs are in how sleeping, waiting, children and queues interact, so they must be tested together. The reference predicts every engine call exactly, including which runs a `claim` returns and what `next_wake_at` says. The model test and the old simulator stay as they are for steps, retries and sleeps.

**D149. A step that waits passes its position to `park`.** The engine could look at all recorded waits of the run instead. But a wait whose branch the code no longer calls would then keep the run awake, or wake it in a loop.

**D150. `next_wake_at` ignores the deadlines of a queue without a free slot.** Such a run is due but can't be claimed, and a worker that sleeps "until the deadline" would poll without a pause.

**D151. Python: a waiting async run is parked only when no branch can go on.** A task counts as unable to go on if it waits in `recv_async` or `result_async`, or if it has unfinished tasks of its own and isn't executing a step itself (it is then assumed to be waiting for them). As long as any other task is alive, the run keeps its lease and asks again, at most every second. If in doubt, the run stays with its worker: that costs a slot, while parking too early would stop a branch that was about to send the request whose answer is awaited. Known gap, documented: a task that has started other tasks and then awaits something that is neither a step nor one of them (such as `asyncio.sleep`) is not seen as busy.

**D152. Python names.** `belaydb.send`, `recv`, `start_child` and their `_async` forms in workflows, `app.send` and `handle.send` outside, `app.queue(name, max_running=, rate=(n, seconds))`, `queue=` on `app.start` and `start_child`. A timed-out wait raises `WaitTimeoutError` instead of returning `None`, because `None` can be a message. A child's failure raises the same `WorkflowFailedError` or `WorkflowCancelledError` as `handle.result()` outside. Steps are recorded as `recv:<topic>`, `send:<topic>`, `child:<workflow>` and `result:<run id>`, so a changed topic or target is a divergence (G10) and visible in `belaydb show`.

**D153. The crash tests get families of runs instead of a second writer.** Parent and child, one message from outside and one from the child. The checker demands that each step and its effect are there together, which an acknowledgement alone can't show. Queues and timeouts are left to the simulator: a queue's limit concerns live processes, and nothing about it is lost in a crash that the lease tests don't cover.

**D154. The upgrade test uses a file written by the published 0.1.0**, kept as `sdk/python/tests/data/v0.1.0.sqlite3` together with its script. Rejected: building an old database from the old migrations, which would share our mistakes about what 0.1.0 really wrote. Each release should add such a file.

**D155 (replaced by D156). Parallel sleeps stay one after the other for now.** Found while testing the upgrade: the first branch that sleeps suspends the run before the second has stored its sleep, so two parallel sleeps of an hour take two hours. 0.1.0 does the same. Documented; `park` offers a way to fix it, as a task of its own.

**D156. A sleep in an async workflow is a wait (replaces D155).** `Engine::begin_sleep` stores a row in `waits` with a deadline and neither topic nor target, and returns `WaitOutcome`; the checkpoint is written only once the deadline has passed. The SDK then parks the run like for `recv`, when no branch can go on. So parallel sleeps overlap, each with its own deadline, and a sleep no longer interrupts a step in another branch. A run parked only at sleeps gets `waiting = 0`, so it counts as sleeping and no message wakes it. No migration: the table allows it. `Engine::sleep` (one transaction, checkpoint at once) stays for sync workflows, which have one line only, and its checkpoints from 0.1.0 still mean "over". Rejected: writing the checkpoint at once and comparing its deadline on lookup, because then every reader of the history has to know that a finished step may be unfinished. Not changed: the delay before a retry still suspends the whole run.

**D157. A branch that is asking the engine counts as busy.** Found while reading for D156: the main line, with a task already waiting, was taken for "waits for its tasks" while its own `recv` was still on the way to the engine. The run could then be parked without that second wait, and its message would wake nobody.

**D158. A sleep also suspends a run that has made no progress for a second (extends D151).** A branch may be blocked by something belaydb can't see, such as an `asyncio.Semaphore` held by the sleeping one. By D151 alone the run would keep its worker for the whole sleep, and with a manual clock `run_worker(until_idle=True)` would never return; 0.1.0 suspended such a run at once. Suspending is safe here because the deadline always ends the sleep and the code starts again from its history. For `recv` it isn't: without a timeout, the interrupted branch might be the one that sends the message, and nothing would wake the run. Rejected: keeping the old immediate suspension, which causes the problem that D156 solves.

**D159. CI: each system's Python tests wait only for their own wheel (changes PY8).** `needs` waits for a whole matrix, so on 2026-12-22 a shortage of macOS runners at GitHub kept the Python tests from running on any system. Now `python.yml` calls `python-one-os.yml` once per system. Rejected: building and testing in one job, which would no longer test the wheel on a clean machine; and dropping macOS, which would leave a supported system untested. `release.yml` still waits for all systems, on purpose: nothing is published that wasn't tested everywhere.

**D160. A second copy of SQLite in the process is ruled out by an assumption (A7) for now.** Found when the upgrade test first ran on Linux: it read the file with Python's `sqlite3` while the engine had it open, and the engine then got "disk I/O error". Measured on Linux: the read deletes the engine's `-wal` file, and everything acknowledged afterwards is lost if the process crashes. Documented at once, because it breaks G1 and G3 silently. The planned fix is for the engine to check, before acknowledging, that its `-wal` file is still the one it opened. It affects how G5 (transactional steps) can be offered to Python: not through the user's own `sqlite3` connection.
