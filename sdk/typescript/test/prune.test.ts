// Deleting old runs (API.md 13, G14).
import assert from "node:assert/strict";
import { test } from "node:test";

import * as belaydb from "belaydb";
import { fixture, pause } from "./helpers.ts";

const HOUR = 3_600_000;

function define(app: belaydb.App): belaydb.Workflow<[fail?: boolean], string> {
  const one = app.step("one", () => 1);
  return app.workflow("flow", async (fail = false) => {
    await one();
    if (fail) throw new Error("no");
    return "done";
  });
}

async function exists(app: belaydb.App, id: string): Promise<boolean> {
  try {
    await app.handle(id).status();
    return true;
  } catch (error) {
    if (error instanceof belaydb.NotFoundError) return false;
    throw error;
  }
}

test("g14: prune deletes what finished long enough ago", async (t) => {
  const { app, clock, drain } = fixture(t);
  const flow = define(app);
  await app.start(flow, [], { workflowId: "ok" });
  await app.start(flow, [true], { workflowId: "bad" });
  await drain();
  await app.start(flow, [], { workflowId: "open" });
  clock.advanceMs(HOUR - 1);
  assert.equal(await app.prune({ olderThanMs: HOUR, failed: true }), 0);
  clock.advanceMs(1);
  assert.equal(await app.prune({ olderThanMs: HOUR }), 1);
  assert.deepEqual([await exists(app, "ok"), await exists(app, "bad")], [false, true]);
  assert.equal(await app.prune({ olderThanMs: HOUR, failed: true }), 1);
  assert.deepEqual([await exists(app, "bad"), await exists(app, "open")], [false, true]);
  // The id is free again: this is a new run.
  assert.equal(await (await app.start(flow, [], { workflowId: "ok" })).status(), "pending");
  for (let i = 0; i < 150; i++) await app.start(flow, []); // more than one batch
  await drain();
  assert.equal(await app.prune({ olderThanMs: 0 }), 152);
});

test("prune refuses wrong arguments and workflow code", async (t) => {
  const { app, drain } = fixture(t);
  await assert.rejects(app.prune({} as belaydb.PruneOptions), TypeError);
  await assert.rejects((app.prune as unknown as () => Promise<number>).call(app), TypeError);
  await assert.rejects(app.prune({ olderThanMs: -1 }), RangeError);
  const failed = "yes" as unknown as boolean;
  await assert.rejects(app.prune({ olderThanMs: 1, failed }), TypeError);
  assert.throws(() => new belaydb.App("unused.db", { retentionMs: 0 }), RangeError);
  const bad = app.workflow("bad", () => app.prune({ olderThanMs: 1 }));
  const run = await app.start(bad, []);
  await drain();
  await assert.rejects(run.result({ timeoutMs: 0 }), /workflow code/);
});

test("g14: workers prune by themselves with retentionMs", async (t) => {
  const { app, clock, path, drain } = fixture(t);
  const flow = define(app);
  for (let i = 0; i < 230; i++) await app.start(flow, [], { workflowId: `run-${i}` });
  await app.start(flow, [true], { workflowId: "bad" });
  await drain();
  clock.advanceMs(HOUR);
  await drain();
  assert.ok(await exists(app, "run-0"), "nothing is deleted unless it is asked for");
  let deleted = 0;
  const other = new belaydb.App(path, {
    clock,
    retentionMs: HOUR,
    log: (e) => (deleted += e.event === "runs_pruned" ? (e.runs as number) : 0),
  });
  try {
    define(other);
    await other.runWorker({ untilIdle: true }); // more than one batch
    assert.equal(deleted, 230);
    assert.ok(await exists(app, "bad"), "a failed run may still be retried");
    assert.equal(await app.prune({ olderThanMs: 0 }), 0);
  } finally {
    await other.close();
  }
});

test("a worker whose run was pruned drops it like a lost lease", async (t) => {
  const { app, clock, path, log } = fixture(t, { leaseMs: 60_000 });
  const second = new belaydb.App(path, { clock, leaseMs: 60_000, log: () => {} });
  let go = (): void => {};
  const held = new Promise<void>((r) => (go = r));
  const setUp = (a: belaydb.App, wait: Promise<void>) => {
    const step = a.step("step", () => wait);
    return a.workflow("flow", async () => await step());
  };
  const flow = setUp(app, held);
  setUp(second, Promise.resolve());
  try {
    await app.start(flow, [], { workflowId: "a" });
    const stop = new AbortController();
    // With a second slot it could take its own expired run back.
    const first = app.runWorker({ signal: stop.signal, concurrency: 1 });
    while (!log.some((e) => e.event === "run_started")) await pause(5);
    clock.advanceMs(60_001);
    await second.runWorker({ untilIdle: true });
    assert.equal(await second.prune({ olderThanMs: 0 }), 1);
    go();
    while (!log.some((e) => e.event === "lease_lost")) await pause(5);
    stop.abort();
    await first;
    assert.ok(!log.some((e) => e.level === "warn" || e.level === "error"), JSON.stringify(log));
  } finally {
    go();
    await second.close();
  }
});
