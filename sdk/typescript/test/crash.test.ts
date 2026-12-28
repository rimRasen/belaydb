// Real worker processes, killed at random moments (G1, G3, G4, G5, G8, G9).
import assert from "node:assert/strict";
import { type ChildProcess, spawn } from "node:child_process";
import { once } from "node:events";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

import * as belaydb from "belaydb";
import { pause, tempFile } from "./helpers.ts";

const PER_KILL = 8;
const KILLS = Number(process.env.BELAYDB_KILLS ?? 12);

/** Call it again while the database is busy, as `retryable` tells callers to do.
 * SQLite's write lock isn't fair: on a slow machine two workers can keep it from
 * this process for longer than the busy timeout of 5 s (seen on Windows). That
 * breaks no promise. A lock that is never given back still fails the test. */
async function whenFree<T>(call: () => Promise<T>): Promise<T> {
  for (let left = 5; ; left--) {
    try {
      return await call();
    } catch (error) {
      if (!(error instanceof belaydb.StorageError && error.retryable && left > 0)) throw error;
    }
  }
}

test("g1_g3_g4_g5_g8_g9: killed workers lose and repeat nothing", { timeout: 110_000 }, async (t) => {
  const workers = new Set<ChildProcess>();
  const path = tempFile(t, async () => {
    for (const w of workers) w.kill("SIGKILL");
    await app.close();
  });
  const effects = `${path}.effects`;
  const app = new belaydb.App(path);
  await app.transaction((tx) => tx.execute("CREATE TABLE booked (n INTEGER)")); // no UNIQUE: count
  const job = app.workflow("job", (_n: number): unknown => 0); // executed by the workers only

  const program = fileURLToPath(new URL("crash-worker.ts", import.meta.url));
  const start = async (): Promise<ChildProcess> => {
    const w = spawn(process.execPath, [...process.execArgv.filter((a) => a.startsWith("--exp")), program, path, effects], {
      stdio: ["ignore", "pipe", "inherit"],
    });
    workers.add(w);
    // Without the second one, a worker that can't start would look like a hang.
    const died = once(w, "exit").then(([code]) => {
      throw new Error(`a worker ended before it was ready, exit code ${code}`);
    });
    died.catch(() => {}); // later exits are the kills
    await Promise.race([once(w.stdout!, "data"), died]);
    return w;
  };
  let [one, two] = await Promise.all([start(), start()]);
  const runs: belaydb.WorkflowHandle[] = [];
  for (let kill = 0; kill < KILLS; kill++) {
    // Work first, so that the kill comes in the middle of it.
    const batch = Array.from({ length: PER_KILL }, async () => {
      const n = runs.length;
      runs.push(app.handle(`job-${n}`));
      const run = await whenFree(() => app.start(job, [n], { workflowId: `job-${n}` }));
      assert.equal(await whenFree(() => run.send(n * 10, { idempotencyKey: "m" })), true);
    });
    await Promise.all(batch);
    await pause(Math.random() * 60);
    const gone = once(one, "exit");
    one.kill("SIGKILL");
    await gone;
    workers.delete(one);
    [one, two] = [two, await start()];
  }
  for (const [n, run] of runs.entries()) {
    const expected = [`${n}first`, n, `${n}l1${n}l2`, `${n}r`, n * 10, `${n}child`];
    assert.deepEqual(await run.result({ timeoutMs: 60_000 }), expected);
  }
  // G5: each row exactly once, although the steps may have been repeated.
  const { rows } = await app.query("SELECT n, count(*) AS c FROM booked GROUP BY n ORDER BY n");
  assert.deepEqual(rows, runs.map((_, n) => ({ n, c: 1 })));
  // G4: whoever sees a step twice sees the same key.
  const keys = new Map<string, Set<string>>();
  const lines = readFileSync(effects, "utf8").trim().split("\n");
  for (const line of lines) {
    const [n, place, key] = line.split(" ") as [string, string, string];
    keys.set(`${n} ${place}`, (keys.get(`${n} ${place}`) ?? new Set()).add(key));
  }
  assert.equal(keys.size, runs.length * 5);
  for (const [place, found] of keys) assert.equal(found.size, 1, place);
  // Else no kill came in the middle of a step, and this has shown nothing.
  assert.ok(lines.length > keys.size, "no step was interrupted");
  t.diagnostic(`${KILLS} kills, ${lines.length - keys.size} steps repeated`);
});
