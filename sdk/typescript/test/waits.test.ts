// Messages, children, queues (API.md 8, 9) and transactions (10).
import assert from "node:assert/strict";
import { test } from "node:test";

import * as belaydb from "belaydb";
import { fixture } from "./helpers.ts";

test("g9: a message is taken once, in order, and also before the run waits", async (t) => {
  const { app, clock, drain } = fixture(t);
  const flow = app.workflow("flow", async () => {
    const got = [await belaydb.recv("x"), await belaydb.recv("x")];
    await belaydb.sleep(1000);
    return got;
  });
  const run = await app.start(flow, []);
  assert.equal(await run.send({ n: 1 }, { topic: "x", idempotencyKey: "k" }), true);
  assert.equal(await run.send({ n: 9 }, { topic: "x", idempotencyKey: "k" }), false);
  await drain();
  assert.equal(await run.status(), "pending");
  await run.send(2, { topic: "x" });
  await drain();
  clock.advanceMs(1000);
  await drain();
  assert.deepEqual(await run.result({ timeoutMs: 0 }), [{ n: 1 }, 2]);
});

test("recv gives up after its timeout, for good", async (t) => {
  const { app, clock, drain } = fixture(t);
  const flow = app.workflow("flow", async () => {
    try {
      return await belaydb.recv("x", { timeoutMs: 500 });
    } catch (e) {
      assert.ok(e instanceof belaydb.WaitTimeoutError);
      await belaydb.sleep(1000);
      return "nothing";
    }
  });
  const run = await app.start(flow, []);
  await drain();
  clock.advanceMs(500);
  await drain();
  await run.send("late", { topic: "x" });
  clock.advanceMs(1000);
  await drain();
  assert.equal(await run.result({ timeoutMs: 0 }), "nothing");
});

test("g8: children are started once; results and errors come back", async (t) => {
  const { app, clock, drain } = fixture(t);
  let started = 0;
  const child = app.workflow("child", async (n: number) => {
    started++;
    if (n < 0) throw new RangeError("negative");
    return n * 2;
  });
  const parent = app.workflow("parent", async () => {
    const good = await belaydb.startChild(child, [4]);
    const bad = await belaydb.startChild(child, [-1], { workflowId: "bad" });
    await belaydb.sleep(1000);
    const value = await good.result();
    const error = await bad.result().catch((e: unknown) => e);
    assert.ok(error instanceof belaydb.WorkflowFailedError);
    const gone = await belaydb.send("bad", 1).catch((e: Error) => e.name);
    return [value, error.errorType, gone];
  });
  const run = await app.start(parent, []);
  await drain();
  clock.advanceMs(1000);
  await drain();
  assert.deepEqual(await run.result({ timeoutMs: 0 }), [8, "RangeError", "AlreadyFinishedError"]);
  assert.equal(started, 2);
});

test("a queue holds runs back", async (t) => {
  const { app, clock, drain } = fixture(t);
  await app.queue("slow", { maxRunning: 1, rate: { limit: 2, periodMs: 60_000 } });
  let [now, most, done] = [0, 0, 0];
  const work = app.step("work", async () => {
    most = Math.max(most, ++now);
    await new Promise((r) => setTimeout(r, 5));
    now--;
  });
  const flow = app.workflow("flow", async () => (await work(), ++done));
  for (let i = 0; i < 3; i++) await app.start(flow, [], { queue: "slow" });
  await drain();
  assert.deepEqual([most, done], [1, 2]);
  clock.advanceMs(60_000);
  await drain();
  assert.equal(done, 3);
  await assert.rejects(app.start(flow, [], { queue: "unknown" }), RangeError);
});

test("g5: a transaction step commits with its result, or not at all", async (t) => {
  const { app, clock, drain } = fixture(t);
  await app.transaction((tx) => tx.execute("CREATE TABLE paid (id TEXT PRIMARY KEY, amount INTEGER CHECK (amount > 0))"));
  let tries = 0;
  const pay = app.transactionStep("pay", (tx, id: string, amount: number) => {
    tries++;
    tx.execute("INSERT INTO paid VALUES (:id, 5)", { id: `${id}-first` });
    const { changes } = tx.execute("INSERT INTO paid VALUES (?, ?)", [id, amount]);
    return changes;
  }, { retry: { maxAttempts: 2, initialBackoffMs: 0 } });
  const flow = app.workflow("flow", async (id: string, amount: number) => {
    const n = await pay(id, amount).catch((e: belaydb.StepError) => e.errorType);
    await belaydb.sleep(1000);
    return n;
  });
  const good = await app.start(flow, ["a", 1]);
  const bad = await app.start(flow, ["b", -1]);
  await drain();
  await drain();
  clock.advanceMs(1000);
  await drain();
  assert.equal(await good.result({ timeoutMs: 0 }), 1);
  assert.equal(await bad.result({ timeoutMs: 0 }), "SqlError");
  assert.equal(tries, 3);
  const { rows } = await app.query("SELECT id, amount FROM paid ORDER BY amount");
  assert.deepEqual(rows, [{ id: "a", amount: 1 }, { id: "a-first", amount: 5 }]);
});

test("g5: an async function in a transaction is refused and undone", async (t) => {
  const { app, drain } = fixture(t);
  await app.transaction((tx) => tx.execute("CREATE TABLE t (n)"));
  const insert = async (tx: belaydb.Transaction): Promise<void> => void tx.execute("INSERT INTO t VALUES (1)");
  await assert.rejects(app.transaction(insert), /returned a promise/);
  const step = app.transactionStep("step", insert);
  const run = await app.start(app.workflow("flow", () => step()), []);
  await drain();
  await assert.rejects(run.result({ timeoutMs: 0 }), /returned a promise/);
  assert.deepEqual((await app.query("SELECT count(*) AS n FROM t")).rows, [{ n: 0 }]);
});

test("SQL values keep their value and type", async (t) => {
  const { app } = fixture(t);
  await app.transaction((tx) => tx.execute("CREATE TABLE t (v)"));
  const big = 2n ** 62n;
  const values = [null, true, 5, 1.5, big, "é", new Uint8Array([1, 2])];
  const types = await app.transaction((tx) =>
    values.map((v) => tx.execute("INSERT INTO t VALUES (?) RETURNING v, typeof(v) AS type", [v]).rows[0]!),
  );
  assert.deepEqual(types.map((r) => r.type), ["null", "integer", "integer", "real", "integer", "text", "blob"]);
  assert.deepEqual(types.map((r) => r.v), [null, 1, 5, 1.5, big, "é", Buffer.from([1, 2])]);
  for (const v of [undefined, NaN, new Date()] as never[]) {
    await assert.rejects(app.query("SELECT ?", [v]), TypeError);
  }
  await assert.rejects(app.query("DELETE FROM t"), belaydb.SqlError);
  await assert.rejects(app.transaction((tx) => tx.execute("DELETE FROM steps")), belaydb.SqlError);
});
