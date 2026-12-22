// A process for crash.test.ts: works until it is killed. Not a test itself.
import { appendFileSync } from "node:fs";

import * as belaydb from "belaydb";

const [path, effects] = process.argv.slice(2) as [string, string];
const app = new belaydb.App(path, { leaseMs: 400, maxRecoveries: 1000 });

const act = app.step("act", async (n: number, place: string) => {
  // What the outside world sees: at least once, always with the same key.
  appendFileSync(effects, `${n} ${place} ${belaydb.idempotencyKey()}\n`);
  await new Promise((r) => setTimeout(r, Math.random() * 15));
  return `${n}${place}`;
});
const book = app.transactionStep("book", (tx, n: number) => {
  tx.execute("INSERT INTO booked (n) VALUES (?)", [n]);
  return n;
});
const child = app.workflow("child", async (n: number) => await act(n, "child"));
app.workflow("job", async (n: number) => {
  const first = await act(n, "first");
  const booked = await book(n);
  const [left, right] = await belaydb.parallel([
    async () => (await act(n, "l1")) + (await act(n, "l2")),
    async () => {
      await belaydb.sleep(5);
      return await act(n, "r");
    },
  ]);
  const message = await belaydb.recv<number>();
  const handle = await belaydb.startChild(child, [n]);
  return [first, booked, left, right, message, await handle.result()];
});
process.stdout.write("ready\n");
await app.runWorker({ pollIntervalMs: 20, concurrency: 4 });
