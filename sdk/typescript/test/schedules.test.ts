// Schedules (API.md 16, G16).
import assert from "node:assert/strict";
import { test } from "node:test";

import * as belaydb from "belaydb";
import { fixture } from "./helpers.ts";

const HOUR = 3_600_000;

test("g16: a workflow starts at its times", async (t) => {
  const { app, clock, drain } = fixture(t);
  const seen: unknown[] = [];
  const report = app.workflow("report", async (kind: string) => {
    seen.push([belaydb.currentWorkflowId(), kind]);
  });
  await app.queue("slow", { maxRunning: 1 });
  const options = { timezone: "Europe/Berlin", queue: "slow", maxDelayMs: 60_000 };
  await app.schedule("daily", "30 8 * * *", report, ["sales"], options);
  assert.deepEqual(await app.schedules(), [
    {
      name: "daily",
      workflow: "report",
      cron: "30 8 * * *",
      ...options,
      nextAt: new Date("2026-01-01T07:30:00Z"),
    },
  ]);
  clock.advanceMs(7.5 * HOUR - 1);
  await drain();
  assert.deepEqual(seen, []);
  clock.advanceMs(1);
  await drain();
  assert.deepEqual(seen, [["daily@2026-01-01T07:30:00Z", "sales"]]);
  // The next day too late: left out.
  clock.advanceMs(24 * HOUR + 60_001);
  await drain();
  assert.equal(seen.length, 1);
  const [info] = await app.schedules();
  assert.deepEqual(info?.lastAt, new Date("2026-01-01T07:30:00Z"));
  assert.deepEqual(info?.nextAt, new Date("2026-01-03T07:30:00Z"));

  assert.equal(await app.unschedule("daily"), true);
  assert.equal(await app.unschedule("daily"), false);
  assert.deepEqual(await app.schedules(), []);
});

test("g16: after a pause only the latest missed time runs", async (t) => {
  const { app, clock, drain } = fixture(t);
  const seen: string[] = [];
  const tick = app.workflow("tick", async () => {
    seen.push(belaydb.currentWorkflowId());
  });
  await app.schedule("t", "*/5 * * * *", tick, []);
  clock.advanceMs(10 * HOUR + 60_000);
  await app.schedule("t", "*/5 * * * *", tick, []); // as at every start of the program
  await drain();
  assert.deepEqual(seen, ["t@2026-01-01T10:00:00Z"]);
});

test("schedule refuses wrong arguments and workflow code", async (t) => {
  const { app, drain } = fixture(t);
  const flow = app.workflow("flow", async () => {});
  const every = "* * * * *";
  await assert.rejects(app.schedule("s", "@daily", flow, []), /5 fields/);
  await assert.rejects(app.schedule("s", "@daily", flow, []), RangeError);
  await assert.rejects(app.schedule("s", every, flow, [], { timezone: "Berlin" }), /time zone/);
  await assert.rejects(app.schedule("s", every, flow, [], { queue: "nowhere" }), /nowhere/);
  await assert.rejects(app.schedule("s", every, flow, [], { maxDelayMs: 0 }), RangeError);
  await assert.rejects(app.schedule("", every, flow, []), RangeError);
  await assert.rejects(app.schedule("s", 5 as unknown as string, flow, []), TypeError);
  assert.deepEqual(await app.schedules(), []);

  const uses = [
    () => app.schedule("s", every, flow, []),
    () => app.unschedule("s"),
    () => app.schedules(),
  ];
  for (const [i, use] of uses.entries()) {
    const run = await app.start(app.workflow(`bad${i}`, use as () => Promise<unknown>), []);
    await drain();
    await assert.rejects(run.result({ timeoutMs: 0 }), /can't be used in workflow code/);
  }
});
