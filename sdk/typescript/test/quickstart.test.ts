// The README's quickstart, killed in the middle as the README says.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { copyFileSync, existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { dirname, join } from "node:path";
import { createInterface } from "node:readline";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

const sdk = dirname(dirname(fileURLToPath(import.meta.url)));
const example = join(sdk, "examples", "quickstart.mjs");

test("g3: the quickstart continues after a kill", { timeout: 60_000 }, async (t) => {
  // Below the package, so that it finds `belaydb`.
  const dir = mkdtempSync(join(sdk, "test", "tmp-"));
  t.after(() => rmSync(dir, { recursive: true, force: true, maxRetries: 10, retryDelay: 50 }));
  const program = join(dir, "quickstart.mjs");
  copyFileSync(example, program);
  const execute = async (killAt?: string): Promise<string[]> => {
    const child = spawn(process.execPath, [program], { cwd: dir, stdio: ["ignore", "pipe", "inherit"] });
    const gone = new Promise((resolve) => child.once("exit", resolve));
    const lines: string[] = [];
    for await (const line of createInterface({ input: child.stdout })) {
      lines.push(line);
      if (line === killAt) child.kill("SIGKILL");
    }
    await gone;
    return lines;
  };
  const computing = (from: number, to: number): string[] =>
    Array.from({ length: to - from + 1 }, (_, i) => `computing ${from + i} * ${from + i} ...`);
  assert.deepEqual(await execute("computing 4 * 4 ..."), computing(1, 4));
  // 1 to 3 were finished. 4 was not, so it runs again.
  assert.deepEqual(await execute(), [...computing(4, 8), "result: 204"]);
  assert.deepEqual(await execute(), ["result: 204"]);
});

test("the README shows the tested quickstart", { skip: !existsSync(join(sdk, "README.md")) }, () => {
  const text = (path: string): string => readFileSync(path, "utf8").replaceAll("\r\n", "\n");
  assert.ok(text(join(sdk, "README.md")).includes("```js\n" + text(example) + "```"));
});
