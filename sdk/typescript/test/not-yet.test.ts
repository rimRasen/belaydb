// Steps that say "not yet" (API.md 18, G18).
import assert from "node:assert/strict";
import { test } from "node:test";

import * as belaydb from "belaydb";
import { NotYet, StepError, parallel, recv } from "belaydb";
import { fixture, pause } from "./helpers.ts";

test("g18: the step runs again at its time, not before, and is one step", async (t) => {
  const { app, clock, drain } = fixture(t);
  const start = clock.nowMs();
  const looks: number[] = [];
  const look = app.step("look", async () => {
    looks.push(clock.nowMs() - start);
    if (looks.at(-1)! < 2500) throw new NotYet(1000);
    return "ready";
  });
  const run = await app.start(app.workflow("flow", () => look()), []);
  await drain();
  for (let i = 0; i < 40; i++) {
    clock.advanceMs(100);
    await drain();
  }
  assert.equal(await run.result({ timeoutMs: 0 }), "ready");
  assert.deepEqual(looks, [0, 1000, 2000, 3000]);
  assert.deepEqual((await run.history()).map((s) => s.name), ["look"]);
});

test("g18: it uses up no retries, and failures count in a row", async (t) => {
  const { app, clock, drain } = fixture(t);
  let calls = 0;
  const flaky = app.step(
    "flaky",
    async () => {
      calls++;
      if (calls > 10 || calls % 2 === 1) throw new Error("no network");
      throw new NotYet(1000);
    },
    { retry: { maxAttempts: 2, initialBackoffMs: 0, maxBackoffMs: 0 } },
  );
  const flow = app.workflow("flow", async () => {
    try {
      await flaky();
    } catch (e) {
      assert.ok(e instanceof StepError);
      return [e.errorType, e.attempts];
    }
    return [];
  });
  const run = await app.start(flow, []);
  await drain();
  for (let i = 0; i < 6; i++) {
    clock.advanceMs(1000);
    await drain();
  }
  assert.deepEqual(await run.result({ timeoutMs: 0 }), ["Error", 12]);
});

test("g18: the timeout counts from the first not yet; the log has no error before", async (t) => {
  const { app, clock, drain, log } = fixture(t);
  const start = clock.nowMs();
  const looks: number[] = [];
  const look = app.step("look", async () => {
    looks.push(clock.nowMs() - start);
    throw new NotYet(1000, { timeoutMs: 1500 });
  });
  const flow = app.workflow("flow", async () => {
    try {
      await look();
    } catch (e) {
      assert.ok(e instanceof StepError);
      await belaydb.sleep(100); // so that this is replayed
      return [e.stepName, e.errorType, e.errorMessage, e.attempts];
    }
    return [];
  });
  const run = await app.start(flow, []);
  await drain();
  for (let i = 0; i < 17; i++) {
    clock.advanceMs(100);
    await drain();
  }
  const message = 'the step still said "not yet" after 1500 ms';
  const expected = ["look", "WaitTimeoutError", message, 3];
  assert.deepEqual(await run.result({ timeoutMs: 0 }), expected);
  assert.deepEqual(looks, [0, 1000, 1500]);
  const steps = log.filter((e) => e.event.startsWith("step_"));
  assert.deepEqual(
    steps.map((e) => [e.level, e.event]),
    [["debug", "step_not_yet"], ["debug", "step_not_yet"], ["info", "step_failed"]],
  );
  assert.equal(steps[0]!.wakeAtMs, start + 1000);
  assert.equal(steps[2]!.errorType, "WaitTimeoutError");
});

test("g18: another branch is not interrupted", async (t) => {
  const { app, clock, drain } = fixture(t);
  let looks = 0;
  let executed = 0;
  const look = app.step("look", async () => {
    if (++looks < 4) throw new NotYet(50);
    return "ready";
  });
  const slow = app.step("slow", async () => {
    executed++;
    for (let i = 0; i < 100; i++) {
      await pause(20);
      clock.advanceMs(20);
    }
    return "slow";
  });
  const flow = app.workflow("flow", () => parallel([() => look(), () => slow()]));
  const run = await app.start(flow, []);
  await drain();
  assert.deepEqual(await run.result({ timeoutMs: 0 }), ["ready", "slow"]);
  assert.deepEqual([looks, executed], [4, 1]);
});

test("g18: a message for another branch does not bring the look forward", async (t) => {
  const { app, clock, drain } = fixture(t);
  const looks: number[] = [];
  const got: unknown[] = [];
  const start = clock.nowMs();
  const look = app.step("look", async () => {
    looks.push(clock.nowMs() - start);
    if (looks.length === 1) throw new NotYet(1000);
  });
  const flow = app.workflow("flow", async () => {
    await parallel([() => look(), async () => void got.push(await recv())]);
  });
  const run = await app.start(flow, []);
  await drain();
  clock.advanceMs(400);
  await run.send("hello");
  await drain();
  assert.deepEqual(got, ["hello"]);
  assert.deepEqual(looks, [0]);
  clock.advanceMs(600);
  await drain();
  assert.deepEqual(looks, [0, 1000]);
  assert.equal(await run.status(), "completed");
});

test("g18: a transaction step undoes its SQL", async (t) => {
  const { app, clock, drain } = fixture(t);
  await app.transaction((tx) => tx.execute("CREATE TABLE seen (n INTEGER)"));
  let looks = 0;
  const note = app.transactionStep("note", (tx) => {
    tx.execute("INSERT INTO seen VALUES (1)");
    if (++looks === 1) throw new NotYet(1000);
    return "ready";
  });
  const run = await app.start(app.workflow("flow", () => note()), []);
  const count = async (): Promise<unknown> =>
    (await app.query("SELECT count(*) AS n FROM seen")).rows[0]!.n;
  await drain();
  assert.equal(await count(), 0);
  clock.advanceMs(1000);
  await drain();
  assert.equal(await run.result({ timeoutMs: 0 }), "ready");
  assert.equal(await count(), 1);
});

test("the run is suspended although another branch awaits something unknown", async (t) => {
  const { app, clock, drain } = fixture(t);
  let open = (): void => {};
  const gate = new Promise<void>((resolve) => (open = resolve));
  let looks = 0;
  const look = app.step("look", async () => {
    if (++looks === 1) throw new NotYet(1000);
  });
  const flow = app.workflow("flow", () => parallel([() => look(), () => gate]));
  const run = await app.start(flow, []);
  await drain(); // would not return if the run stayed in memory
  assert.equal(looks, 1);
  open();
  clock.advanceMs(1000);
  await drain();
  assert.equal(await run.status(), "completed");
});

test("g18: cancelling ends the wait", async (t) => {
  const { app, clock, drain } = fixture(t);
  let looks = 0;
  const look = app.step("look", async () => {
    looks++;
    throw new NotYet(1000);
  });
  const run = await app.start(app.workflow("flow", () => look()), []);
  await drain();
  await run.cancel();
  clock.advanceMs(5000);
  await drain();
  assert.equal(looks, 1);
  assert.equal(await run.status(), "cancelled");
});

test("a worker that is stopped gives a run back whose step is never ready", async (t) => {
  const { app } = fixture(t);
  const stop = new AbortController();
  let looks = 0;
  const look = app.step("look", async () => {
    if (++looks === 5) stop.abort();
    throw new NotYet(0);
  });
  const run = await app.start(app.workflow("flow", () => look()), []);
  await app.runWorker({ signal: stop.signal });
  assert.equal(await run.status(), "pending");
});

test("NotYet outside a workflow, and its arguments", async (t) => {
  const { app } = fixture(t);
  const look = app.step("look", async () => {
    throw new NotYet(1000);
  });
  await assert.rejects(look(), (e) => e instanceof NotYet && e.afterMs === 1000);
  for (const bad of [-1, Number.NaN, Number.POSITIVE_INFINITY]) {
    assert.throws(() => new NotYet(bad), RangeError);
    assert.throws(() => new NotYet(1, { timeoutMs: bad }), RangeError);
  }
  assert.throws(() => new NotYet("1" as never), TypeError);
});
