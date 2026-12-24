// The worker (API.md 6), closing, and what is written to the file.
import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import { test } from "node:test";

import * as belaydb from "belaydb";
import { fixture, pause, tempFile } from "./helpers.ts";

test("a stopping worker lets steps finish and hands the run back", async (t) => {
  const { app, log } = fixture(t);
  const stop = new AbortController();
  const done: string[] = [];
  const step = app.step("step", async (name: string) => {
    if (name === "one") stop.abort();
    await pause(20);
    done.push(name);
  });
  const flow = app.workflow("flow", async () => {
    await step("one");
    await step("two");
    return "end";
  });
  const run = await app.start(flow, []);
  await app.runWorker({ signal: stop.signal });
  assert.deepEqual(done, ["one"]);
  assert.equal((await run.history()).length, 1);
  // Handed back, not left until the lease expires: the clock stands still.
  await app.runWorker({ untilIdle: true });
  assert.equal(await run.result({ timeoutMs: 0 }), "end");
  assert.deepEqual(done, ["one", "two"]);
  assert.ok(!log.some((e) => e.level === "warn" || e.level === "error"), JSON.stringify(log));
});

test("stopping also ends a worker whose runs wait", async (t) => {
  const { app } = fixture(t);
  const stop = new AbortController();
  const flow = app.workflow("flow", () =>
    belaydb.parallel([() => belaydb.recv(), () => new Promise(() => {})]),
  );
  await app.start(flow, []);
  setTimeout(() => stop.abort(), 50);
  await app.runWorker({ signal: stop.signal });
});

test("g6: a run whose worker is gone is taken over; the old one can't write", async (t) => {
  const { app, clock, path, log } = fixture(t, { leaseMs: 60_000 });
  const second = new belaydb.App(path, { clock, leaseMs: 60_000, log: () => {} });
  let go = (): void => {};
  const held = new Promise<void>((r) => (go = r));
  const define = (a: belaydb.App, name: string, wait: Promise<void>) => {
    const step = a.step("step", async () => (await wait, name));
    return a.workflow("flow", async () => await step());
  };
  const flow = define(app, "first", held);
  define(second, "second", Promise.resolve());
  const run = await app.start(flow, []);
  const stop = new AbortController();
  // With a second slot it could take its own expired run back.
  const first = app.runWorker({ signal: stop.signal, concurrency: 1 });
  while (!log.some((e) => e.event === "run_started")) await pause(5);
  await second.runWorker({ untilIdle: true });
  assert.equal(await run.status(), "pending");
  clock.advanceMs(60_000); // the lease is over, as if the process were frozen
  await second.runWorker({ untilIdle: true });
  go();
  while (!log.some((e) => e.event === "lease_lost")) await pause(5);
  stop.abort();
  await first;
  await second.close();
  assert.equal(await run.result({ timeoutMs: 0 }), "second");
});

test("a step that blocks the event loop keeps its lease", async (t) => {
  const path = tempFile(t, () => Promise.all([app.close(), other.close()]));
  const log: string[] = [];
  // Not shorter: on a slow disk a renewal alone can take some 100 ms.
  const app = new belaydb.App(path, { leaseMs: 1500, log: (e) => log.push(e.event) });
  const other = new belaydb.App(path);
  const flow = app.workflow("flow", async () => await block());
  const block = app.step("block", () => {
    const end = performance.now() + 4000;
    while (performance.now() < end);
    return "done";
  });
  const run = await app.start(flow, []);
  await app.runWorker({ untilIdle: true });
  assert.equal(await run.result({ timeoutMs: 0 }), "done");
  assert.ok(!log.includes("lease_lost"));
});

test("runs of unknown workflows are left to others and hide nothing", async (t) => {
  const { app, path, clock, drain, log } = fixture(t);
  const other = new belaydb.App(path, { clock });
  const theirs = other.workflow("theirs", () => "other");
  const runs = [];
  for (let i = 0; i < 12; i++) runs.push(await other.start(theirs, []));
  const mine = await app.start(app.workflow("mine", () => "mine"), []);
  await app.runWorker({ untilIdle: true, concurrency: 1 });
  assert.equal(await mine.result({ timeoutMs: 0 }), "mine");
  assert.equal(log.filter((e) => e.event === "workflow_unknown").length, 1);
  await drain();
  await other.runWorker({ untilIdle: true });
  for (const run of runs) assert.equal(await run.result({ timeoutMs: 0 }), "other");
  await other.close();
});

test("a running worker sees new runs, messages and deadlines by itself", async (t) => {
  const path = tempFile(t, () => app.close());
  const app = new belaydb.App(path);
  const flow = app.workflow("flow", async () => {
    await belaydb.sleep(30);
    return await belaydb.recv<number>();
  });
  const worker = app.runWorker({ pollIntervalMs: 20 });
  const run = await app.start(flow, []);
  await pause(60);
  await run.send(5);
  assert.equal(await run.result({ timeoutMs: 5000, pollIntervalMs: 5 }), 5);
  const waiting = await app.start(flow, []);
  await waiting.cancel();
  await assert.rejects(waiting.result(), belaydb.WorkflowCancelledError);
  await app.close(); // stops the worker, too
  await worker;
  assert.ok(!existsSync(`${path}-wal`), "the last one to close cleans up");
  await assert.rejects(run.status(), /closed/);
});

test("logs hold no payloads, and a broken log function harms nothing", async (t) => {
  const { app, log, drain } = fixture(t, {});
  const step = app.step("step", (s: string) => {
    throw new Error(s);
  });
  const run = await app.start(app.workflow("flow", (s: string) => step(s)), ["SECRET"]);
  await drain();
  await assert.rejects(run.result(), /SECRET/);
  assert.ok(log.length >= 4);
  assert.ok(!JSON.stringify(log).includes("SECRET"));

  t.mock.method(console, "error", () => {});
  const path = tempFile(t, () => broken.close());
  const broken = new belaydb.App(path, {
    log: () => {
      throw new Error("log");
    },
  });
  const fine = await broken.start(broken.workflow("flow", () => 1), []);
  await broken.runWorker({ untilIdle: true });
  assert.equal(await fine.result(), 1);
});

test("calls in the wrong place are refused", async (t) => {
  const { app, drain } = fixture(t);
  const flow = app.workflow("flow", async (what: string) => {
    if (what === "query") await app.query("SELECT 1");
    if (what === "start") await app.start(flow, ["start"]);
    if (what === "send") await app.send("x", 1);
    if (what === "transaction") await app.transaction(() => 0);
    if (what === "close") await app.close();
    if (what === "key") belaydb.idempotencyKey();
    if (what === "sleep") await inStep();
  });
  const inStep = app.step("inStep", () => belaydb.sleep(1));
  for (const what of ["query", "start", "send", "transaction", "close", "key", "sleep"]) {
    const run = await app.start(flow, [what]);
    await drain();
    await assert.rejects(run.result({ timeoutMs: 0 }), belaydb.WorkflowFailedError, what);
  }
  assert.throws(() => belaydb.sleep(1), belaydb.NotInWorkflowError);
  assert.throws(() => belaydb.currentWorkflowId(), belaydb.NotInWorkflowError);
  await assert.rejects(app.handle("nobody").status(), belaydb.NotFoundError);
});
