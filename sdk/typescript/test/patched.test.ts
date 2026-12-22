// Changing workflow code under unfinished runs (API.md 15).
import assert from "node:assert/strict";
import { test, type TestContext } from "node:test";

import * as belaydb from "belaydb";
import { tempFile } from "./helpers.ts";

const DAY = 86_400_000;
type Step = () => Promise<string>;

/** Deployments one after the other over the same file. */
function deployments(t: TestContext) {
  let app: belaydb.App | undefined;
  const path = tempFile(t, () => app?.close());
  const clock = new belaydb.ManualClock();
  return {
    clock,
    async next(): Promise<{ app: belaydb.App; step: (name: string) => Step; drain(): Promise<void> }> {
      await app?.close();
      const current = (app = new belaydb.App(path, { clock, log: () => {} }));
      return {
        app: current,
        step: (name) => current.step(name, async () => name),
        drain: () => current.runWorker({ untilIdle: true }),
      };
    },
  };
}

test("old runs finish with the old code, new runs take the new", async (t) => {
  const { clock, next } = deployments(t);
  const v1 = await next();
  const old = [v1.step("first"), v1.step("a"), v1.step("b"), v1.step("last")] as const;
  const flow1 = v1.app.workflow("flow", async () => {
    const got = [await old[0](), await old[1](), await old[2]()];
    await belaydb.sleep(DAY);
    return [...got, await old[3]()];
  });
  await v1.app.start(flow1, [], { workflowId: "old" });
  await v1.drain();

  const v2 = await next();
  const s = Object.fromEntries(["first", "a", "b", "c", "last"].map((n) => [n, v2.step(n)]));
  const flow2 = v2.app.workflow("flow", async () => {
    const got = [await s.first!()];
    if (await belaydb.patched("p")) got.push(await s.c!());
    else got.push(await s.a!(), await s.b!());
    await belaydb.sleep(DAY);
    return [...got, await s.last!()];
  });
  await v2.app.start(flow2, [], { workflowId: "new" });
  await v2.drain();
  clock.advanceMs(DAY);
  await v2.drain();
  const result = (id: string) => v2.app.handle(id).result({ timeoutMs: 0 });
  assert.deepEqual(await result("old"), ["first", "a", "b", "last"]);
  assert.deepEqual(await result("new"), ["first", "c", "last"]);
  // g4: it used up no position, so the keys of the steps stay as they were.
  const steps = await v2.app.handle("new").history();
  assert.deepEqual(steps.map((x) => x.index), [0, 1, 2, 3]);
});

test("a change before, inside and after parallel branches", async (t) => {
  for (const ranBefore of [true, false]) {
    const { clock, next } = deployments(t);
    const define = (v: Awaited<ReturnType<typeof next>>, isNew: boolean) => {
      const [a, b, c, d, e] = ["a", "b", "c", "d", "e"].map(v.step) as [Step, Step, Step, Step, Step];
      const patched = async (name: string) => isNew && (await belaydb.patched(name));
      return v.app.workflow("flow", async () => {
        const got = (await patched("before")) ? [await c()] : [];
        const both = await belaydb.parallel([
          async () => ((await patched("inside")) ? await d() : await a()),
          async () => {
            await belaydb.sleep(DAY);
            return await b();
          },
        ]);
        // The old run hasn't come here yet, so it takes this change.
        return [...got, ...both, ...((await patched("after")) ? [await e()] : [])];
      });
    };
    const v1 = await next();
    const flow1 = define(v1, false);
    if (ranBefore) {
      await v1.app.start(flow1, [], { workflowId: "w" });
      await v1.drain();
    }
    const v2 = await next();
    const run = await v2.app.start(define(v2, true), [], { workflowId: "w" });
    await v2.drain();
    clock.advanceMs(DAY);
    await v2.drain();
    const expected = ranBefore ? ["a", "b", "e"] : ["c", "d", "b", "e"];
    assert.deepEqual(await run.result({ timeoutMs: 0 }), expected);
  }
});

test("patched outside a workflow, or with a bad name", async (t) => {
  assert.throws(() => belaydb.patched("p"), belaydb.NotInWorkflowError);
  const v = await deployments(t).next();
  const flow = v.app.workflow("flow", async () => {
    assert.throws(() => belaydb.patched(""));
    return await belaydb.patched("ok");
  });
  const run = await v.app.start(flow, []);
  await v.drain();
  assert.equal(await run.result({ timeoutMs: 0 }), true);
});
