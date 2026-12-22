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
