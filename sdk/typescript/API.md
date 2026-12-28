# TypeScript SDK: the contract

What the package `belaydb` for Node promises. If code and this file disagree, one of them is a bug. Why it is so: DECISIONS D170 to D185. The guarantees G1 to G13 are in [`spec/guarantees.md`](../../spec/guarantees.md).

Needs Node 22.13 or newer. ES modules; `require("belaydb")` works too. **All times are in milliseconds** (Python: seconds).

## 1. Example

```ts
import { App, sleep } from "belaydb";

const app = new App("shop.db");
const charge = app.step("charge", async (order: string) => pay(order), { retry: { maxAttempts: 5 } });
const ship = app.step("ship", async (order: string) => post(order));

const checkout = app.workflow("checkout", async (order: string) => {
  const payment = await charge(order);
  await sleep(24 * 60 * 60 * 1000); // a day, across restarts
  await ship(order);
  return payment;
});

await app.start(checkout, ["o-1"], { workflowId: "checkout-o-1" });
await app.runWorker();
```

## 2. App

`new App(path, options?)` opens the file or creates it, on the calling thread. Options: `leaseMs` (30000), `synchronous` ("full" or "normal"; "normal" weakens G1 and logs `durability_warning`), `maxRecoveries` (20), `maxPayloadBytes` (2 MiB; at least 128 KiB), `transactionTimeoutMs` (4000), `retentionMs` (section 13; default: nothing is deleted), `telemetry` (section 14; default: none), `clock` (a `ManualClock`, for tests), `log` (section 6).

`await app.close()` stops the App's workers, waits for them, then closes the file. Afterwards every call throws a `BelayError`. `await using app = new App(…)` does the same. In a workflow or a step it throws, because it would wait for itself.

## 3. Workflows and steps

- `app.workflow(name, fn)` and `app.step(name, fn, options?)` return functions. The names are stored with the runs: changing one breaks runs in flight. 1 to 255 bytes, no control characters. A workflow name can be defined once per App.
- Called in workflow code, a step returns its recorded result if there is one. Otherwise it runs, and its result is recorded before the promise resolves (G3). Called anywhere else, also inside another step, it is a plain call.
- **Workflow code must be deterministic.** It runs again from the start after every interruption. Time, random numbers, files and network belong in steps.
- **Values** (arguments of runs, results, messages): null, booleans, finite numbers, strings, arrays, plain objects. Anything else throws a `TypeError` that names the place. `undefined` becomes null; as a property it is left out. The value that code gets is always the one read back from JSON.
- A result that can't be stored throws the `TypeError` into the workflow; nothing is recorded, although the step ran.
- Step options: `retry` (`maxAttempts` 3, `initialBackoffMs` 1000, doubling up to `maxBackoffMs` 60000; without `retry` one try), `timeoutMs`, `checkArgs` (true).
- A step that fails for good throws a `StepError` with `stepName`, `errorType`, `errorMessage`, `attempts`. Between tries the run is suspended. `attempts` counts all executions.
- `timeoutMs` fails the try with a `TimeoutError` and aborts `abortSignal()`. JavaScript can't stop a function: one that ignores the signal goes on, and its effects still happen.
- With `checkArgs`, a recorded result is refused if the arguments differ (G10). Plain data, dates and byte arrays count by value, other objects by class name.
- `idempotencyKey()` in a step: the same key for every try of this step of this run (G4). Steps run at least once.
- `currentWorkflowId()` in a workflow or a step.
- If the code no longer matches the history (another step, other arguments, a recorded step of the main line not called), the run fails with `DivergenceError` (G10).
- **Suspension doesn't unwind the code.** When a run is suspended, given up or handed back, the promise that the code waits for never settles: no `catch` and no `finally` runs. Don't rely on `finally` to release something outside of steps.
- When the workflow's function returns while steps are still running, they are finished and recorded first. A failing step that nobody waits for doesn't end the process.

## 4. Starting and observing runs

- `await app.start(workflow, args, { workflowId?, queue? })` returns a handle. The run is on disk when it resolves (G1). The same id again starts nothing and returns the existing run (G2); with other arguments it logs `input_mismatch`; for another workflow it throws `WorkflowConflictError`.
- `app.handle(workflowId)` doesn't check that the run exists.
- Handle: `status()` ("pending", "completed", "failed", "cancelled"), `result({ timeoutMs?, pollIntervalMs? })` (throws `WorkflowFailedError`, `WorkflowCancelledError`, `WaitTimeoutError`), `send()`, `cancel()` (also unfinished children), `retry()` (a failed run, from where it failed), `history()` (`{ branch, index, name, ok, value }[]`). Unknown ids throw `NotFoundError`.

## 5. Sleep

`await sleep(ms)`: the end is stored first, so a restart doesn't make it longer. While all branches of a run wait, it uses no place in a worker.

## 6. Workers

`await app.runWorker({ concurrency?, pollIntervalMs?, untilIdle?, signal? })`

- Executes up to `concurrency` (10) runs at a time, on the event loop. Looks for new work every `pollIntervalMs` (1000), and at once when a run ends or a deadline is reached. Any number of processes may work on one file.
- Ends when `signal` is aborted or the App closed: running steps finish and are recorded, then the runs are handed back. With `untilIdle`, ends when nothing can be executed now.
- A native thread renews leases, so a step that blocks the event loop keeps its run. A run of a dead process is taken over after `leaseMs` (G6).
- Storage errors are logged and tried again, except `DatabaseReplacedError`, which ends the worker.
- Runs of workflows that the App doesn't define are left to other workers.
- `log(entry)` gets `{ level, event, message, … }`. Entries hold no payloads and no messages of errors that your code threw. The default writes warnings and errors to stderr.

## 7. Parallel branches

`await parallel([() => a(), () => b()])` runs each function as a branch with steps numbered on its own, and returns all results. It waits for all of them; if some failed, it then throws the error of the first in the list.

`Promise.all([step1(), step2()])` is fine for single steps that are called directly. Branches of several steps need `parallel`: if a step is called while an earlier one of the same branch hasn't settled, the run fails with `ParallelStepsError`. Don't use `Promise.race` with steps: which one wins may differ on a replay. Use `timeoutMs`.

## 8. Messages

- In workflows: `await send(workflowId, value, { topic?, idempotencyKey? })` (exactly once), `await recv(topic?, { timeoutMs? })` (in order, each message once, G9). After the timeout `recv` throws `WaitTimeoutError`, also on every replay.
- Outside: `app.send(…)` and `handle.send(…)`; with an `idempotencyKey`, repeating is safe. All return false if the key was known. A finished run throws `AlreadyFinishedError`.

## 9. Children and queues

- `await startChild(workflow, args, { workflowId?, queue? })` in a workflow starts another run exactly once (G8) and returns a `ChildHandle`; `await handle.result({ timeoutMs? })` waits for it without using a worker's place.
- `await app.queue(name, { maxRunning?, rate?: { limit, periodMs } })` creates a queue or replaces its limits, for all processes. Starting in an unknown queue throws a `RangeError`.

## 10. Your own tables

- `app.transactionStep(name, (tx, ...args) => …, options?)`: its SQL and its result are committed together (G5), so its effects happen exactly once.
- `await app.transaction((tx) => …)` outside workflow code; `await app.query(sql, params?)` for reading.
- The function must not be async: a returned promise undoes the transaction and throws a `TypeError`. `tx.execute(sql, params?)` **blocks the event loop** until SQLite has answered, and nobody else can write meanwhile, so keep it short.
- `execute` and `query` return `{ rows, columns, changes, lastInsertRowid }`. Rows are objects by column name; of two columns with one name the last counts. Parameters: an array for `?`, an object for `:name`. Whole numbers are stored as integers; integers beyond 2^53 come back as `bigint`.
- Not allowed: belaydb's own tables, names starting with `belaydb_`, `COMMIT` and the like, `ATTACH`, temporary tables, most `PRAGMA`s. Errors are `SqlError` with `sqliteCode`.

## 11. Across languages

One file can be used by Python and TypeScript at the same time: the command line, handles, messages and queues work across both. A *run* belongs to the language that started executing it. Don't define the same workflow name in both.

## 12. Command line

`npx belaydb --help`: the same program as in the Python and Rust packages.

## 13. Deleting old runs

- `await app.prune({ olderThanMs, failed? })` deletes completed and cancelled runs that finished at least so long ago, with `failed: true` failed ones, too, and returns how many. It can't be undone. G14 says what is kept although it is old enough. In workflow code it throws; in a step it is allowed. Afterwards the id is unknown (`NotFoundError`) and free: starting it starts a new run.
- With the App option `retentionMs`, every worker does this by itself, never for failed runs: at its start, then about once a minute, and at once again while there is more. With `untilIdle` it returns only after all of it is deleted. Log events: `runs_pruned` and `prune_failed`.

## 14. Telemetry

With the App option `telemetry`, the module `@opentelemetry/api` of the application (`import * as otel from "@opentelemetry/api"`), workers record spans and metrics through it. Anything else throws `TypeError` before a file is created. Names, attributes, outcomes and what is never recorded are the same as in section 17 of the [Python contract](../python/api/s17-telemetry.md). belaydb sends nothing itself and does not depend on the package. Log event: `telemetry_failed`, for the first failure of an App.

## 15. Changing workflow code

`await patched(name)` returns whether this run may take the changed code called `name` from here on (G15). `false` if the run was already past this place with the old code. The rules are those of section 18 of the [Python contract](../python/api/s18-changing-code.md). The place is the one of the call, not of the `await`. The name follows the rules for step names. Outside a workflow or inside a step it throws `NotInWorkflowError`. Without `await`, the promise counts as true in an `if`: TypeScript reports that as an error, JavaScript doesn't.

## 16. Schedules

`await app.schedule(name, cron, workflow, args, { timezone, queue, maxDelayMs })` creates a schedule in the database or replaces it (G16); workers then start the workflow at the planned times. `await app.unschedule(name)` deletes it and returns whether there was one. `await app.schedules()` returns all as `ScheduleInfo`: `name`, `workflow`, `cron`, `timezone`, `queue`, `maxDelayMs`, `nextAt` and `lastAt` as `Date`; what isn't set is missing. The rules are those of section 19 of the [Python contract](../python/api/s19-schedules.md). A wrong cron expression, time zone, queue, name or `maxDelayMs` throws `RangeError`, a wrong type `TypeError`. In workflow code all three throw a `BelayError`.

## 17. Going on in a fresh round

`await continueAsNew(...args)` ends this round of the run and calls the workflow again from its beginning, as the same run but with these arguments and an empty history (G17). The rules are those of section 20 of the [Python contract](../python/api/s20-continue-as-new.md), with these differences: the promise never settles, so `finally` blocks don't run either; and it throws `BelayError` while any operation of the workflow is unfinished, also a step that was called without `await`. The number and types of the arguments are not checked.

## 18. A step that says "not yet"

`throw new NotYet(afterMs, { timeoutMs? })` in a step: it has nothing to return yet and is executed again after `afterMs`. That is no failure: it uses up no retries, and `maxAttempts` counts the failures since the last one. After `timeoutMs`, counted from the first "not yet", the step fails with a `StepError` whose `errorType` is `WaitTimeoutError`. The rules are those of section 21 of the [Python contract](../python/api/s21-not-yet.md) (G18). Other branches go on meanwhile, as beside a sleep. Log event: `step_not_yet` (debug). If the workflow's function returns while a step that nobody awaits is waiting, the run ends without it. Wrong numbers throw `RangeError`, other types `TypeError`.
