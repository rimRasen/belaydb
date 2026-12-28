# TypeScript guide

> **Status: alpha.** Built and tested, not on npm yet. The contract is
> `sdk/typescript/API.md`; where they disagree, that file wins.

For Node 22.13 or newer. Until the package is released, build it from a
checkout; `sdk/typescript/README.md` says how. If words like *replay* are new
to you, read [Concepts](concepts.md) first.

## A first workflow

```ts
import { App, idempotencyKey, sleep } from "belaydb";

const app = new App("orders.db"); // one SQLite file, created if missing

const charge = app.step(
  "charge",
  async (orderId: string, cents: number) =>
    payments.charge(orderId, cents, { key: idempotencyKey() }),
  { retry: { maxAttempts: 5 }, timeoutMs: 30_000 },
);
const sendReceipt = app.step("sendReceipt", async (orderId: string, chargeId: string) => {
  await email.send(orderId, chargeId);
});

const processOrder = app.workflow("processOrder", async (orderId: string, cents: number) => {
  const receipt = await charge(orderId, cents);
  await sleep(3_600_000); // an hour, in milliseconds; survives restarts
  await sendReceipt(orderId, receipt.id);
  return receipt.id;
});

const run = await app.start(processOrder, ["o-42", 1999], { workflowId: "order-o-42" });
await app.runWorker(); // until the App is closed
```

`payments` and `email` stand for your own code.

**All times are in milliseconds.** The Python package uses seconds, so
`sleep(60)` copied from there sleeps for 60 thousandths of a second.

## The rules for workflow code

After every interruption the workflow's function runs again from the top, and
finished steps return their saved results. So:

1. **Everything that can differ belongs in a step:** the time, random numbers,
   files, the network. If the code calls other steps than its history has, the
   run fails instead of using wrong results.
2. **Use `parallel` for branches with several steps**, not `Promise.all`:

   ```ts
   const [a, b] = await parallel([
     async () => summarize(await fetchPage(urlA)),
     async () => summarize(await fetchPage(urlB)),
   ]);
   ```

   `Promise.all([step1(), step2()])` is fine for single steps. If you mix them
   up, the run fails with an error that says so. JavaScript doesn't tell
   belaydb which branch a call comes from, and guessing could swap results.
3. **Don't use `Promise.race` with steps.** Another one may win on the replay.
   Use `timeoutMs`.
4. **Don't count on `finally`.** While a run sleeps or waits, its function is
   simply dropped: the promise it waits for never settles, so neither `catch`
   nor `finally` runs. Open and close things inside one step.
5. **Changing the steps while runs are unfinished** needs `patched`: see
   [Changing workflow code](changing-code.md).

## What a step returns

Plain JSON: null, booleans, finite numbers, strings, arrays, plain objects. For
a `Date`, a `Map`, `NaN` and the like you get a `TypeError` that names the
place. `JSON.stringify` would change them silently, and the replay would see
something else than the first run.

Steps run **at least once**: one that was interrupted runs again. Give
`idempotencyKey()` to the other side, so that it can ignore the repetition.

A step that computes for long blocks Node's event loop, as always in Node. Its
run is still not taken away from it: a separate thread renews the reservation.

## Messages, children, queues

They work as in [the guide for them](messaging.md), whose examples are in
Python. The names here:

| Python | TypeScript |
|---|---|
| `belaydb.recv("topic", timeout=60)` | `await recv("topic", { timeoutMs: 60_000 })` |
| `belaydb.send(id, value)` | `await send(id, value)` |
| `belaydb.start_child(flow, 1)` | `await startChild(flow, [1])` |
| `app.queue("q", max_running=5)` | `await app.queue("q", { maxRunning: 5 })` |

## Waiting for something outside

A step that has nothing to return yet says so, and is executed again later:

```ts
const waitForBuild = app.step("waitForBuild", async (build: string) => {
  const state = await askTheServer(build);
  // Asked again in a minute, for up to three days.
  if (state === "running") throw new NotYet(60_000, { timeoutMs: 3 * 24 * 3_600_000 });
  return state;
});
```

This is no failure and uses up no retries, and the history doesn't grow. After
three days the step fails with a `StepError` whose `errorType` is
`"WaitTimeoutError"`. [More about it](python.md#waiting-for-something-outside), in
the Python guide.

## Your own tables

`app.transactionStep` commits your SQL and the step's result together, so it
takes effect exactly once ([how it works](transactions.md)):

```ts
const book = app.transactionStep("book", (tx, account: string, cents: number) => {
  tx.execute("UPDATE accounts SET cents = cents - ? WHERE id = ?", [cents, account]);
});
```

The function must not be `async`. It holds the only write lock and blocks the
event loop, so keep it short.

**Don't open the same file with `better-sqlite3`, `node:sqlite` or the like in a
process that uses belaydb** (Linux and macOS). Two copies of SQLite in one
process don't see each other's locks, and data can be lost. Use `app.query()`,
or another process.

## Tests

Time stands still with a `ManualClock`:

```ts
const clock = new ManualClock();
const app = new App(file, { clock });
// … define the workflow, start a run …
await app.runWorker({ untilIdle: true }); // until it sleeps
clock.advanceMs(3_600_000);
await app.runWorker({ untilIdle: true });
assert.equal(await run.status(), "completed");
```

## With Python

Both languages can use one file at the same time: they see each other's runs
and can send each other messages. A run stays with the language that started
executing it, so don't define the same workflow name in both.

## What is tested, and what isn't

The guarantees come from the Rust engine, which all SDKs share. On top, the
tests of this package kill real worker processes at random moments and check
that no confirmed result is lost, that transaction steps took effect exactly
once, and that repeated steps saw the same key. Not tested: power loss through
this package (only through the engine), Bun and Deno.
