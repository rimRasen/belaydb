// Going on in a fresh round (API.md 17, G17).
import assert from "node:assert/strict";
import { test } from "node:test";

import * as belaydb from "belaydb";
import { fixture } from "./helpers.ts";

test("g17: each round starts with its arguments and no history", async (t) => {
  const { app, clock, drain } = fixture(t);
  const seen: [number, string][] = [];
  const work = app.step("work", async (n: number) => {
    seen.push([n, belaydb.idempotencyKey()]);
    return n;
  });
  const loop = app.workflow("loop", async (n: number, total: number): Promise<number> => {
    total += await work(n);
    await belaydb.sleep(1000);
    if (n < 4) await belaydb.continueAsNew(n + 1, total);
    return total;
  });
  const run = await app.start(loop, [1, 0], { workflowId: "w" });
  for (let i = 0; i < 4; i++) {
    await drain();
    clock.advanceMs(1000);
  }
  await drain();
  assert.equal(await run.result(), 10);
  assert.deepEqual(seen.map(([n]) => n), [1, 2, 3, 4]);
  assert.equal(new Set(seen.map(([, key]) => key)).size, 4);
  assert.equal((await run.history()).length, 2);
});

test("not while something else is unfinished, nor in a branch", async (t) => {
  const { app, drain } = fixture(t);
  const work = app.step("work", async () => {});
  const leftover = app.workflow("leftover", async (again?: boolean) => {
    if (again) return; // so that a wrong yes fails here and doesn't loop
    const open = work();
    try {
      await belaydb.continueAsNew(true);
    } finally {
      await open;
    }
  });
  const branch = app.workflow("branch", async (again?: boolean) => {
    if (!again) await belaydb.parallel([() => belaydb.continueAsNew(true)]);
  });
  for (const workflow of [leftover, branch]) {
    const run = await app.start(workflow, []);
    await drain();
    await assert.rejects(run.result(), /unfinished/);
  }
  await assert.rejects(belaydb.continueAsNew(), belaydb.NotInWorkflowError);
});

test("g10: a step left out of the round is a divergence", async (t) => {
  const { app, clock, drain } = fixture(t);
  let old = true;
  const work = app.step("work", async () => {});
  const loop = app.workflow("loop", async (n: number) => {
    if (old) {
      await work();
      await belaydb.sleep(5000);
    }
    if (n < 3) await belaydb.continueAsNew(n + 1);
  });
  const run = await app.start(loop, [1]);
  await drain();
  old = false;
  clock.advanceMs(5000);
  await drain();
  await assert.rejects(run.result(), /diverged/);
});
