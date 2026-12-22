// Parts whose mistakes would show only by chance, or only in old databases.
import assert from "node:assert/strict";
import { test } from "node:test";

import { fingerprint } from "../dist/fingerprint.js";
import { Branch, type Run } from "../dist/run.js";

test("two results in the same instant don't hide misused parallel steps (D182)", async () => {
  let stopped = 0;
  const run = { dead: false, busier() {}, progress() {}, stopWith: () => void stopped++ };
  const branch = new Branch(run as unknown as Run, "");
  let finish = (): void => {};
  const both = new Promise<void>((resolve) => (finish = resolve));
  const step = (): Promise<void> => branch.operation("step", () => both);
  const line = async (): Promise<void> => {
    await step();
    await step();
  };
  void Promise.all([line(), line()]);
  finish();
  await new Promise((resolve) => setTimeout(resolve, 20));
  assert.equal(stopped, 1);
});

test("g10: fingerprints stay as they are: they are in databases", () => {
  const args = [null, true, 1.5, "é", [1, "2"], { b: 1, a: undefined, c: { d: 2n } }, new Date(0), new Uint8Array([1])];
  assert.equal(fingerprint(args), "js1:0a879b6d6758ba0f13cb6831333c5944");
  assert.equal(fingerprint([1, undefined]), fingerprint([1]));
  assert.equal(fingerprint([{ a: 1, b: 2 }]), fingerprint([{ b: 2, a: 1 }]));
  const different = [[1], ["1"], [[1]], [1, 1], [{ a: 1 }], [{ b: 1 }], [true], [null, 1], ["a", "b"], ["ab"], [new Map()]];
  assert.equal(new Set(different.map((a) => fingerprint(a))).size, different.length);
  const circle: unknown[] = [];
  circle.push(circle);
  assert.equal(fingerprint(circle), undefined);
});
