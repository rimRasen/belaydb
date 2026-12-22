# belaydb

Durable execution that runs inside your app, on a single SQLite file.

Write a workflow as an ordinary function made of steps. The result of every finished step is saved. If the process crashes, the machine restarts or the power fails, the workflow continues where it stopped. There is no server to run.

**In development: not on npm yet.** The Python package has been released.

## Try it: kill it and start it again

Needs Node 22.13 or newer. Save this as `quickstart.mjs`:

```js
import { setTimeout as pause } from "node:timers/promises";
import { App } from "belaydb";

// leaseMs: how long a run stays reserved for a worker that has vanished.
const app = new App("quickstart.db", { leaseMs: 2000 });

const slowSquare = app.step("slowSquare", async (n) => {
  console.log(`computing ${n} * ${n} ...`);
  await pause(1000);
  return n * n;
});

const sumOfSquares = app.workflow("sumOfSquares", async () => {
  let total = 0;
  for (let n = 1; n <= 8; n++) total += await slowSquare(n);
  return total;
});

// The same workflowId again means the same run, not a second one.
const run = await app.start(sumOfSquares, [], { workflowId: "squares-1" });
const worker = app.runWorker();
console.log("result:", await run.result());
await app.close();
await worker;
```

Run it with `node quickstart.mjs`, kill it after a few lines (Ctrl+C, `kill -9` or the task manager), then run it again:

```text
$ node quickstart.mjs
computing 1 * 1 ...
computing 2 * 2 ...
computing 3 * 3 ...
computing 4 * 4 ...
Killed
$ node quickstart.mjs
computing 4 * 4 ...
computing 5 * 5 ...
computing 6 * 6 ...
computing 7 * 7 ...
computing 8 * 8 ...
result: 204
```

Steps 1 to 3 had finished, so their results came from `quickstart.db`. Step 4 was interrupted, so it ran again. That is the rule everywhere: a **finished** step does not run again, an **interrupted** one may.

## More

- [Guide](https://github.com/rimRasen/belaydb/blob/main/docs/src/typescript.md), with the rules for workflow code. **Read them first; there are four.**
- [API contract](https://github.com/rimRasen/belaydb/blob/main/sdk/typescript/API.md)
- [Guarantees](https://github.com/rimRasen/belaydb/blob/main/spec/guarantees.md) and how they are [tested](https://github.com/rimRasen/belaydb/blob/main/docs/src/correctness.md)

## Build it from a checkout

Needs Rust as well. In `sdk/typescript`:

```sh
npm install --ignore-scripts
npm run build:native
npm run build
npm test
```

## Licence

MIT or Apache-2.0, at your option.
