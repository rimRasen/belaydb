import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { TestContext } from "node:test";

import { App, type AppOptions, type LogEntry, ManualClock } from "belaydb";

export interface Fixture {
  app: App;
  clock: ManualClock;
  path: string;
  log: LogEntry[];
  /** Execute what can be executed now. */
  drain(): Promise<void>;
}

/** `close` runs before the file is deleted: hooks run in the order in which
 * they were registered. */
export function tempFile(t: TestContext, close: () => unknown = () => {}): string {
  const dir = mkdtempSync(join(tmpdir(), "belaydb-"));
  t.after(close);
  t.after(() => rmSync(dir, { recursive: true, force: true, maxRetries: 10, retryDelay: 50 }));
  return join(dir, "test.db");
}

/** An App with a clock that stands still, closed after the test. */
export function fixture(t: TestContext, options: AppOptions = {}): Fixture {
  const path = tempFile(t, () => app.close());
  const clock = new ManualClock();
  const log: LogEntry[] = [];
  const app = new App(path, { clock, log: (entry) => log.push(entry), ...options });
  return { app, clock, path, log, drain: () => app.runWorker({ untilIdle: true }) };
}

export const pause = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));
