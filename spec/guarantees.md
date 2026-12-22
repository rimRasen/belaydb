# Guarantees (draft v1, 2026-12-19)

This is the contract the engine makes. Every guarantee gets at least one test that checks it (unit, model-based, simulator, power-loss or crash-loop), and the test names reference the ID. Wording will tighten as the implementation teaches us; changes after v0.1 are breaking changes.

## Definitions

- **Returns** means the call returned success to the caller. A call that errored or never returned promises nothing.
- **Crash** means any of: process killed (`SIGKILL`, `TerminateProcess`), panic, OS crash, or power loss.
- **Run** means one execution of a workflow, identified by its workflow ID.
- **Step position** is (branch, index). A run's main line and each parallel branch started from it number their own step calls from 0 in call order. Branches are numbered when they are started, never by when they run or finish. Where this page says *index* it means this position.

## Assumptions (outside these, guarantees G1 and G3 are void)

- **A1** The database file is on a local disk whose fsync really persists data. Disks or virtual machines that acknowledge fsync without persisting are out of scope; the `doctor` command (planned) will try to detect them.
- **A2** `synchronous=FULL` (the default). With `NORMAL`, the last committed transactions may be lost on power loss (but not on process crash).
- **A3** The file is not on a network file system (NFS, SMB). The engine refuses known network paths.
- **A4** Processes sharing one database file run on the same host. Clock jumps cannot break G6 (writes are fenced by an attempt number stored in the database), but a large forward jump can expire a live lease early, causing an extra re-execution of steps whose results were not yet recorded (allowed by G4).
- **A5** Workflow code is deterministic in which steps each branch calls and in what order, and in the order it starts branches, given the same inputs and step results. In particular it must not depend on which parallel branch finishes first. G10 detects violations that change a step's *name* or its *arguments* at a position. It cannot detect two calls of the same step that swap positions if their arguments look the same to the SDK (objects count only by class) or if the check is turned off for that step, and it checks for recorded steps that are no longer called only on the main line, not in parallel branches.
- **A6** A process opens its own handle on the database. A handle inherited through `fork()` is refused with an error, because SQLite connections do not survive a fork.
- **A7** On Linux and macOS, nothing else in the same process opens the database file while belaydb has it open, in particular not Python's `sqlite3` module. File locks belong to the process there, so a second copy of SQLite does not see the engine's locks, and it empties or deletes files that are in use. On Linux the engine prevents the usual damage with additional locks; what remains is rare, but not excluded. On macOS it only notices that its write-ahead log is gone and then refuses every call (`WalReplaced`); calls acknowledged shortly before can be lost and the file can be damaged. Other processes may read the file.

## Guarantees

| ID | Name | Statement |
|---|---|---|
| G1 | Durable start | Once `start_workflow` returns, the run exists after any crash. |
| G2 | Idempotent start | Starting a workflow ID that already exists never creates a second run; the caller learns the existing run's status. A run that was deleted (G14) no longer exists. |
| G3 | Checkpoint durability | Once `record_step` returns for (run, index), every later lookup returns the recorded outcome byte-for-byte, so a worker that replays the run does not execute the step again. A worker that looked the step up *before* it was recorded (its lease expired while it was stalled) may still execute it once more; it cannot record anything (G6). One exception, on request only: retrying a failed run (G7) discards a recorded *failure* that is the last step of its branch, so that step runs again. |
| G4 | At-least-once steps | A step whose outcome was not recorded may execute again after a crash. A run that loses its worker more than `max_recoveries` times in a row (default 20) without recording a step, a sleep or a step failure is failed instead of being tried forever. Each execution receives the same stable idempotency key derived from (workflow ID, step index) for use with external systems. |
| G5 | Exactly-once transactional steps (v0.2) | The SQL that a transactional step runs through its transaction and the step's checkpoint are committed in one transaction, which also checks the lease (G6): after any crash, either both are present or neither is. If the step fails, its SQL leaves nothing behind. This covers only that SQL, not other effects of the step. |
| G6 | Single owner | At most one lease on a run is valid at any instant. Every write made under a lease (record step, renew, release, complete) checks, in the same transaction, that the run is pending, the lease's owner and attempt number match the stored ones, and the lease has not expired; otherwise it fails with `LeaseLost`. Each claim increments the attempt number, so a worker whose lease expired can never write again for that run, whatever any clock says. |
| G7 | One terminal state | A run reaches at most one terminal state (completed, failed, cancelled), and once reached it never changes by itself. The only way out is an explicit request to retry a *failed* run (`retry_failed`), which puts it back to pending; completed and cancelled are final. |
| G8 | Durable timers | A run suspended by a durable sleep or a retry delay is never handed to a worker (`claim`) before its deadline, measured by the wall clock when the claim commits, and the deadline is stored so no crash loses it. A backward clock jump can only delay waking. Once due, the run is handed out by the next `claim` call; how soon that happens depends on how often workers poll (`next_wake_at` tells them when), and the SDK documents its poll interval. |
| G9 | Messages (v0.2) | Once `send` returns, the message is stored in the destination run and survives any crash. It is taken by at most one `recv` step, in the transaction that records that step, so it is neither lost nor taken twice. A run takes the messages of one topic in the order they were stored. Sends to one run with the same idempotency key store one message. A `send` made as a step of a workflow stores its message exactly once, whatever crashes. A run that waits for a message is handed out again by the first `claim` after the message was stored or the wait's deadline has passed; a message that is there wins over a deadline. |
| G10 | Divergence detection | If on resume a step call's name differs from the name recorded at that index, or from the name of a failed step waiting there for its retry, the engine raises a divergence error before the step runs and never returns another step's outcome. The same holds if the name matches but the fingerprint of the arguments that the SDK passes differs from the recorded one. If workflow code returns without having called every step recorded on the main line, the SDK fails the run with a divergence error instead of completing it. |
| G12 | Queue limits (v0.2) | At any instant at most `max_running` runs of a queue hold a lease, counting expired leases until the run is taken over, across all workers and processes. Within any period of the configured length, measured by the wall clock at the claims, at most `limit` runs of a queue are claimed for the first time. Lowering a limit takes no lease away; it holds for later claims. |
| G13 | Child workflows (v0.2) | Starting a child is a step whose checkpoint and the child run are committed together: after any crash either both exist or neither does, so one call never starts two children. Once a run has reached a terminal state, a step waiting for it gets exactly that result (unless a failed run is retried before the step looks), and a run suspended by that wait is handed out by the next `claim`. Cancelling a run cancels its unfinished children, and theirs, in the same transaction. |
| G14 | Deletion (v0.2) | A run is deleted only on request (`prune`, or a retention time set for the App), with everything that belongs to it, and only if it reached its terminal state at least the requested time ago, measured by the wall clock; a failed run only if that was asked for. A run and all its descendants are deleted in one transaction, and only if this holds for every one of them. A run is kept while another run waits for it; while an unfinished or failed run that is not deleted with it has it recorded as its child; and while its first claim counts for the rate limit of its queue (G12). |
| G15 | Changing code (v0.3) | `patched(name)` gives a run the same answer every time it is asked at the same place: the same branch, position of the next step, and name. The answer is "no" if a step, a failed attempt, a sleep or a wait was ever stored for this branch at that position or later, or for a branch started from there on, even if failing or retrying the run removed it. Else it is "yes", and on disk before the caller gets it. Asking uses up no position, so it changes no idempotency key (G4). A step that was interrupted before anything was stored is not known and doesn't count. |
| G11 | Unsupported setups are loud | Configurations that void G1/G3 (A1–A3) produce a warning or refusal at open time, never silent acceptance. |

## How each is tested

See the correctness report (`docs/src/correctness.md`). G1, G3 and the durability of G7 are tested through the engine under process crash on three OSes and under simulated power loss (LazyFS, Linux) with a negative control; G3, G6, G7 and G10 by the seeded simulator and the model-based test; G2 and G11 by unit tests. G9, G12 and G13 are tested by scenario tests and by a second seeded simulator that compares every answer with an exact reference; G9 and G13 also under process crash and simulated power loss, G12 not. G14 is tested by scenario tests and by the second simulator, not under process crash or power loss of its own: it is one SQLite transaction like every other write. G15 is tested by scenario tests and by random runs that go through two changes of their code with failures, retries and lost executions; a kill of the process only by one test in Python. G5 is tested by scenario tests and under process crash and simulated power loss, not by the simulators.

## Not guaranteed (stated so nobody assumes otherwise)

- Exactly-once effects in external systems. Use the G4 idempotency key.
- That a workflow ID stays used for ever. Once its run is deleted (G14), the ID starts a new run, whose steps have the same idempotency keys.
- Ordering between different runs.
- Throughput or latency numbers; those are benchmarks, not guarantees.
- Durability of the last transactions under `synchronous=NORMAL` and power loss.
- Survival of the database file itself (disk failure). Backups and replication (planned, v0.3) address that with a documented recovery point.

## Open questions

- None.
