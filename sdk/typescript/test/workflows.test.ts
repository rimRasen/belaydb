// Workflows and steps: recording, replay, retries, parallel branches (API.md 3, 5, 7).
import assert from "node:assert/strict";
import { test } from "node:test";

import * as belaydb from "belaydb";
import { fixture, pause } from "./helpers.ts";

test("g3: a step's result is recorded and not computed again", async (t) => {
  const { app, clock, drain } = fixture(t);
  const calls: string[] = [];
  const greet = app.step("greet", async (name: string) => {
    calls.push(name);
    return { text: `hello ${name}` };
  });
  const flow = app.workflow("flow", async (name: string) => {
    const first = await greet(name);
    await belaydb.sleep(60_000);
    return [first.text, (await greet("again")).text];
  });
  const run = await app.start(flow, ["ann"], { workflowId: "w" });
  await drain();
  assert.equal(await run.status(), "pending");
  assert.deepEqual(calls, ["ann"]);
  clock.advanceMs(59_999);
  await drain();
  assert.deepEqual(calls, ["ann"]);
  clock.advanceMs(1);
  await drain();
  assert.deepEqual(await run.result({ timeoutMs: 0 }), ["hello ann", "hello again"]);
  assert.deepEqual(calls, ["ann", "again"]);
  const names = (await run.history()).map((s) => [s.branch, s.index, s.name, s.ok]);
  assert.deepEqual(names, [["", 0, "greet", true], ["", 1, "belaydb.sleep", true], ["", 2, "greet", true]]);
});

test("g2: the same id starts one run", async (t) => {
  const { app, log, drain } = fixture(t);
  let runs = 0;
  const flow = app.workflow("flow", (n: number) => ++runs + n);
  const other = app.workflow("other", () => 0);
  await app.start(flow, [1], { workflowId: "w" });
  const again = await app.start(flow, [2], { workflowId: "w" });
  await drain();
  assert.equal(await again.result({ timeoutMs: 0 }), 2);
  assert.ok(log.some((e) => e.event === "input_mismatch"));
  await assert.rejects(app.start(other, [], { workflowId: "w" }), belaydb.WorkflowConflictError);
});

test("a failing step is tried again after its backoff, then gives up", async (t) => {
  const { app, clock, drain } = fixture(t);
  const keys = new Set<string>();
  let tries = 0;
  const bad = app.step(
    "bad",
    () => {
      tries++;
      keys.add(belaydb.idempotencyKey());
      throw new RangeError("no");
    },
    { retry: { maxAttempts: 3, initialBackoffMs: 1000 } },
  );
  const flow = app.workflow("flow", async () => {
    try {
      await bad();
    } catch (e) {
      assert.ok(e instanceof belaydb.StepError);
      return [e.errorType, e.errorMessage, e.attempts];
    }
  });
  const run = await app.start(flow, []);
  for (const expected of [1, 2, 3]) {
    await drain();
    assert.equal(tries, expected);
    clock.advanceMs(10_000);
  }
  assert.deepEqual(await run.result({ timeoutMs: 0 }), ["RangeError", "no", 3]);
  assert.equal(keys.size, 1, "G4: one key for all tries");
});

test("code can't catch a suspension, and finally doesn't run", async (t) => {
  const { app, clock, drain } = fixture(t);
  const seen: string[] = [];
  const flow = app.workflow("flow", async () => {
    try {
      await belaydb.sleep(1000);
      return "slept";
    } catch {
      seen.push("catch");
    } finally {
      seen.push("finally");
    }
  });
  const run = await app.start(flow, []);
  await drain();
  assert.deepEqual(seen, []);
  clock.advanceMs(1000);
  await drain();
  assert.equal(await run.result({ timeoutMs: 0 }), "slept");
  assert.deepEqual(seen, ["finally"]);
});

test("g10: parallel branches get their own results back, whichever is faster", async (t) => {
  const { app, clock, drain } = fixture(t);
  let round = 0;
  const calls: string[] = [];
  const work = app.step("work", async (branch: string, n: number) => {
    calls.push(`${branch}${n}`);
    await pause(branch === "a" ? 15 : 1);
    return `${branch}${n}`;
  }, { checkArgs: false });
  const line = async (name: string): Promise<string> => (await work(name, 1)) + (await work(name, 2));
  const flow = app.workflow("flow", async () => {
    round++;
    const both = await belaydb.parallel([() => line("a"), () => line("b"), () => 7]);
    await belaydb.sleep(1000);
    return both;
  });
  const run = await app.start(flow, []);
  await drain();
  clock.advanceMs(1000);
  await drain();
  assert.equal(round, 2);
  assert.deepEqual(await run.result({ timeoutMs: 0 }), ["a1a2", "b1b2", 7]);
  assert.equal(calls.length, 4);
  const places = (await run.history()).map((s) => `${s.branch}/${s.index}`);
  assert.deepEqual(places, ["/0", "0/0", "0/1", "1/0", "1/1"]);
});

test("Promise.all is fine for single steps and refused for branches", async (t) => {
  const { app, drain } = fixture(t);
  const work = app.step("work", async (n: number, ms: number) => (await pause(ms), n));
  const fine = app.workflow("fine", async () => {
    const first = await Promise.all([work(1, 9), work(2, 1), belaydb.sleep(0)]);
    return [first, await Promise.all([work(3, 1), work(4, 9)])];
  });
  const line = async (n: number, ms: number): Promise<number> => (await work(n, ms)) + (await work(n, 0));
  const wrong = app.workflow("wrong", async (ms: number) => {
    try {
      return await Promise.all([line(1, ms), line(2, 5)]);
    } catch {
      return "caught";
    }
  });
  const ok = await app.start(fine, []);
  const runs = await Promise.all([0, 5, 10].map((ms) => app.start(wrong, [ms])));
  await drain();
  assert.deepEqual(await ok.result({ timeoutMs: 0 }), [[1, 2, null], [3, 4]]);
  for (const run of runs) {
    await assert.rejects(run.result({ timeoutMs: 0 }), { errorType: "ParallelStepsError" });
  }
});

test("parallel throws the first error of the list, after all are over", async (t) => {
  const { app, drain } = fixture(t);
  const over: string[] = [];
  const fail = app.step("fail", async (name: string, ms: number) => {
    await pause(ms);
    over.push(name);
    throw new Error(name);
  });
  const flow = app.workflow("flow", () => belaydb.parallel([() => fail("slow", 20), () => fail("fast", 0)]));
  const run = await app.start(flow, []);
  await drain();
  await assert.rejects(run.result({ timeoutMs: 0 }), /slow/);
  assert.deepEqual(over, ["fast", "slow"]);
});

test("parallel sleeps run at the same time and suspend the run", async (t) => {
  const { app, clock, drain } = fixture(t);
  const flow = app.workflow("flow", async () => {
    await belaydb.parallel([() => belaydb.sleep(3000), () => belaydb.sleep(5000)]);
    return "over";
  });
  const run = await app.start(flow, []);
  await drain();
  clock.advanceMs(3000);
  await drain();
  assert.equal(await run.status(), "pending");
  clock.advanceMs(2000);
  await drain();
  assert.equal(await run.result({ timeoutMs: 0 }), "over");
});

test("g10: changed code fails the run instead of using wrong results", async (t) => {
  const { app, clock, drain } = fixture(t);
  let version = 1;
  const a = app.step("a", (n: number) => n);
  const b = app.step("b", (n: number) => n);
  const changes: Record<string, () => unknown> = {
    name: () => (version === 1 ? a(1) : b(1)),
    argument: () => a(version),
    dropped: () => (version === 1 ? a(1) : 0),
  };
  const flow = app.workflow("flow", async (kind: string) => {
    await changes[kind]!();
    if (version === 1) await belaydb.sleep(1000);
    return "over";
  });
  const runs = await Promise.all(Object.keys(changes).map((k) => app.start(flow, [k])));
  await drain();
  version = 2;
  clock.advanceMs(1000);
  await drain();
  for (const run of runs) {
    await assert.rejects(run.result({ timeoutMs: 0 }), { errorType: "DivergenceError" });
  }
});

test("a step without await is finished and recorded before the run ends", async (t) => {
  const { app, drain } = fixture(t);
  const slow = app.step("slow", async (fail: boolean) => {
    await pause(10);
    if (fail) throw new Error("nobody looks");
    return 1;
  });
  const flow = app.workflow("flow", (fail: boolean) => {
    void slow(fail);
    return "returned";
  });
  for (const fail of [false, true]) {
    const run = await app.start(flow, [fail]);
    await drain();
    assert.equal(await run.result({ timeoutMs: 0 }), "returned");
    assert.deepEqual((await run.history()).map((s) => s.ok), [!fail]);
  }
});

test("a step that takes too long fails, and its signal is aborted", async (t) => {
  const { app, drain } = fixture(t);
  let aborted = false;
  const slow = app.step(
    "slow",
    async () => {
      belaydb.abortSignal().addEventListener("abort", () => (aborted = true));
      await pause(200);
    },
    { timeoutMs: 10 },
  );
  const run = await app.start(app.workflow("flow", () => slow()), []);
  await drain();
  await assert.rejects(run.result({ timeoutMs: 0 }), /TimeoutError/);
  assert.ok(aborted);
});

test("only plain JSON is stored, and the error says where the rest is", async (t) => {
  const { app, drain } = fixture(t);
  const circle: unknown[] = [];
  circle.push(circle);
  const values: [unknown, RegExp][] = [
    [{ a: [new Date()] }, /\.a\[0\] is a Date/],
    [new Map(), /a Map/],
    [NaN, /NaN/],
    [1n, /bigint/],
    [() => 1, /function/],
    [circle, /contains it/],
  ];
  let i = 0;
  const step = app.step("step", () => values[i]![0]);
  const viaStep = app.workflow("viaStep", () => step());
  const direct = app.workflow("direct", () => values[i]![0]);
  for (; i < values.length; i++) {
    const [value, expected] = values[i]!;
    for (const flow of [viaStep, direct]) {
      const run = await app.start(flow, []);
      await drain();
      await assert.rejects(run.result({ timeoutMs: 0 }), { errorType: "TypeError", message: expected });
    }
    const takes = app.workflow(`takes${i}`, (_: unknown) => 0);
    await assert.rejects(app.start(takes, [value]), expected);
  }
});
