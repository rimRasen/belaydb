// The built package from the outside: `require`, the command line, and one file
// shared with Python (API.md 11, 12).
import assert from "node:assert/strict";
import { execFile, spawnSync } from "node:child_process";
import { createRequire } from "node:module";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

import * as belaydb from "belaydb";
import { fixture, tempFile } from "./helpers.ts";

const run = promisify(execFile);
const cli = fileURLToPath(new URL("./cli.js", import.meta.resolve("belaydb")));

test("require() gives the same module", () => {
  const required = createRequire(import.meta.url)("belaydb") as typeof belaydb;
  assert.equal(required.App, belaydb.App);
  assert.match(belaydb.version, /^\d+\.\d+\.\d+/);
  assert.match(belaydb.sqliteVersion, /^3\./);
});

test("the command line reads the runs and passes on its exit code", async (t) => {
  const { app, path, drain } = fixture(t);
  const step = app.step("step", () => 1);
  await app.start(app.workflow("flow", () => step()), [], { workflowId: "seen" });
  await drain();
  const list = await run(process.execPath, [cli, "list", path]);
  assert.match(list.stdout, /seen/);
  const show = await run(process.execPath, [cli, "show", path, "seen"]);
  assert.match(show.stdout, /step/);
  assert.notEqual(spawnSync(process.execPath, [cli, "show", path, "nobody"]).status, 0);
  assert.notEqual(spawnSync(process.execPath, [cli, "no-such-command"]).status, 0);
});

// A Python with the belaydb package. CI sets it on Linux.
const python = process.env.BELAYDB_PYTHON;

const DEFINE = `
import sys, belaydb
app = belaydb.App(sys.argv[1])

@app.workflow()
def python_flow(name):
    return ["python", name, belaydb.recv()]
`;
const FIRST = `${DEFINE}
app.start(python_flow, "é", workflow_id="py")
app.handle("ts").send({"from": "python"})
app.run_worker(until_idle=True)
print(app.handle("ts").status())
app.close()
`;
const SECOND = `${DEFINE}
app.run_worker(until_idle=True)
print(app.handle("ts").result(timeout=0))
app.close()
`;

test("Python and TypeScript work on one file", { skip: !python && "BELAYDB_PYTHON is not set" }, async (t) => {
  const path = tempFile(t, () => app.close());
  const inPython = async (code: string): Promise<string> => {
    const env = { ...process.env, PYTHONUTF8: "1" };
    return (await run(python!, ["-c", code, path], { env })).stdout.trim();
  };
  const app = new belaydb.App(path);
  const flow = app.workflow("typescript_flow", async (n: number) => {
    const message = await belaydb.recv<{ from: string }>();
    await belaydb.send("py", [1, "two"]);
    return [n, message.from];
  });
  const mine = await app.start(flow, [1], { workflowId: "ts" });
  await app.runWorker({ untilIdle: true });
  // Its worker has to leave our run alone, which has a message by then.
  assert.equal(await inPython(FIRST), "pending");
  await app.runWorker({ untilIdle: true });
  assert.deepEqual(await mine.result({ timeoutMs: 0 }), [1, "python"]);
  assert.equal(await app.handle("py").status(), "pending", "left to Python");
  assert.equal(await inPython(SECOND), "[1, 'python']");
  assert.deepEqual(await app.handle("py").result({ timeoutMs: 0 }), ["python", "é", [1, "two"]]);
});
