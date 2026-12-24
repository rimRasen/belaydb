// The worker (API.md section 6). It claims runs, executes them on the event
// loop, and waits when there are none. A native thread renews the leases.
import type { App, AnyWorkflow } from "./app.ts";
import {
  BelayError,
  DatabaseReplacedError,
  LeaseLostError,
  NotFoundError,
  PayloadTooLargeError,
  StorageError,
  failureOf,
} from "./errors.ts";
import { toJson } from "./json.ts";
import type { Logger, LogLevel } from "./log.ts";
import { type Core, type Lease, native } from "./native.ts";
import { Run, scope } from "./run.ts";
import { checkCount, checkMs } from "./steps.ts";

export interface WorkerOptions {
  /** Runs executed at the same time. Default 10. */
  concurrency?: number;
  /** How often to look for new runs of other processes. Default 1000. */
  pollIntervalMs?: number;
  /** Return when nothing can be executed now. For tests and scripts. */
  untilIdle?: boolean;
  /** Stop when it is aborted: running steps finish, other work is handed back. */
  signal?: AbortSignal;
}

// Shortest wait, so that a due run that can't be claimed yet doesn't make the
// loop spin.
const MIN_WAIT_MS = 5;
// How often a worker looks for old runs, with the option `retentionMs`.
const PRUNE_INTERVAL_MS = 60_000;
// How long a stopping worker waits for steps whose run was dropped.
const LEFTOVERS_MS = 5000;

export class Worker {
  readonly #app: App;
  readonly #core: Core;
  readonly #log: Logger;
  readonly #id = native.randomWorkerId();
  readonly #concurrency: number;
  readonly #pollMs: number;
  readonly #untilIdle: boolean;
  // By execution, not by run id: once a lease has expired, this worker can
  // claim a run again while the old execution is still inside a step (D100).
  readonly #running = new Map<Run, Promise<void>>();
  readonly #executing = new Set<Promise<unknown>>();
  #stopped = false;
  #wake: () => void = () => {};
  #changed = false;
  // When to look for old runs next, in real time.
  #pruneAt: number;

  constructor(app: App, core: Core, log: Logger, options: WorkerOptions) {
    this.#app = app;
    this.#core = core;
    this.#log = log;
    this.#concurrency = checkCount("concurrency", options.concurrency ?? 10);
    this.#pollMs = checkMs("pollIntervalMs", options.pollIntervalMs ?? 1000, 1);
    this.#untilIdle = options.untilIdle ?? false;
    this.#pruneAt = app.retentionMs === undefined ? Infinity : 0;
  }

  /** Running steps finish; nothing new is started. */
  stop(): void {
    this.#stopped = true;
    for (const run of this.#running.keys()) run.stop();
    this.#wake();
  }

  async work(): Promise<void> {
    this.#emit("info", "worker_started", `worker ${this.#id} started`);
    try {
      await this.#loop();
    } finally {
      this.stop();
      await Promise.all(this.#running.values());
      await this.#leftovers();
      this.#emit("info", "worker_stopped", `worker ${this.#id} stopped`);
    }
  }

  #emit(level: LogLevel, event: string, message: string, fields: object = {}): void {
    this.#log({ level, event, message, workerId: this.#id, ...fields });
  }

  async #loop(): Promise<void> {
    while (!this.#stopped) {
      this.#changed = false;
      await this.#prune();
      const free = this.#concurrency - this.#running.size;
      const executing = this.#running.size;
      if (free > 0) {
        const claimed = await this.#storage("claim", () => this.#claim(free));
        if (claimed === undefined) {
          await this.#wait(this.#pollMs);
          continue;
        }
        // Also after runs that we skip: they took places of this claim.
        if (claimed) continue;
      } else {
        // Nothing can be claimed before a run ends, which wakes us.
        await this.#wait(this.#pollMs);
        continue;
      }
      const now = this.#core.engine.nowMs();
      const wake = await this.#storage("reading deadlines", () =>
        this.#core.call((engine) => engine.nextWakeAt()),
      );
      if (wake === undefined) {
        await this.#wait(this.#pollMs);
        continue;
      }
      if (this.#untilIdle && executing === 0) {
        if (wake === null || wake > now) {
          if (performance.now() < this.#pruneAt) return;
          continue; // old runs are left to delete
        }
        await this.#wait(MIN_WAIT_MS); // due, but not claimable yet
        continue;
      }
      const due = wake === null ? this.#pollMs : Math.min(this.#pollMs, wake - now);
      await this.#wait(Math.max(due, MIN_WAIT_MS));
    }
  }

  /** Delete one batch of old runs, if it is time for that (D191). */
  async #prune(): Promise<void> {
    const { retentionMs } = this.#app;
    if (retentionMs === undefined || performance.now() < this.#pruneAt) return;
    let more = false;
    try {
      const pruned = await this.#core.call((engine) => engine.prune(retentionMs, false));
      const { runs } = pruned;
      more = pruned.more;
      if (runs > 0) this.#emit("info", "runs_pruned", `deleted ${runs} old runs`, { runs });
    } catch (error) {
      if (!(error instanceof StorageError) || error instanceof DatabaseReplacedError) throw error;
      const message = `deleting old runs failed (${error.message}); trying again later`;
      this.#emit("warn", "prune_failed", message, { error: error.message });
    }
    this.#pruneAt = performance.now() + (more ? 0 : PRUNE_INTERVAL_MS);
  }

  /** Undefined after a storage error that may pass. */
  async #storage<T>(what: string, f: () => Promise<T>): Promise<T | undefined> {
    try {
      return await f();
    } catch (error) {
      if (!(error instanceof StorageError) || error instanceof DatabaseReplacedError) throw error;
      const message = `${what} failed (${error.message}); trying again after pollIntervalMs`;
      this.#emit("warn", "claim_failed", message, { error: error.message });
      return undefined;
    }
  }

  /** In real time, also with a ManualClock. */
  #wait(ms: number): Promise<void> {
    if (this.#stopped || this.#changed) return Promise.resolve();
    const pruneIn = Math.max(this.#pruneAt - performance.now(), MIN_WAIT_MS);
    return new Promise((resolve) => {
      const timer = setTimeout(done, Math.min(ms, pruneIn));
      function done(): void {
        clearTimeout(timer);
        resolve();
      }
      this.#wake = done;
    });
  }

  /** Claim runs and start them. False if there was nothing for us. */
  async #claim(free: number): Promise<boolean> {
    // More than we have room for, to get past runs of workflows that this App
    // doesn't define: the oldest come first and would hide ours.
    const { skipped } = this.#app;
    const { leases, givenUp } = await this.#core.call((engine) =>
      engine.claim(this.#id, free + skipped.runs.size),
    );
    for (const { workflowId, name } of givenUp) {
      const message =
        `run ${workflowId} failed: its worker died or stalled too many times in a row ` +
        "without finishing a step";
      this.#emit("error", "run_given_up", message, { workflowId, workflow: name });
    }
    let started = 0;
    let news = false;
    const returned: Promise<void>[] = [];
    for (const lease of leases) {
      const known = skipped.runs.has(lease.workflowId);
      const workflow = known ? undefined : this.#app.workflowNamed(lease.name);
      if (workflow && started < free && !this.#stopped) {
        this.#start(lease, workflow);
        started++;
        continue;
      }
      if (!workflow && !known) {
        news = true;
        skipped.runs.add(lease.workflowId);
        if (!skipped.names.has(lease.name)) {
          skipped.names.add(lease.name);
          const message = `workflow ${JSON.stringify(lease.name)} is not defined in this App; leaving its runs to other workers`;
          this.#emit("warn", "workflow_unknown", message, { workflow: lease.name });
        }
      }
      returned.push(this.#giveBack(lease));
    }
    await Promise.all(returned);
    return started > 0 || news;
  }

  async #giveBack(lease: Lease): Promise<void> {
    this.#core.engine.end(lease);
    try {
      await this.#core.call((engine) => engine.release(lease));
    } catch (error) {
      // It is somebody else's already.
      if (error instanceof LeaseLostError || error instanceof NotFoundError) return;
      const { workflowId, name, attempt } = lease;
      const errorType = failureOf(error).type;
      const message = `could not release run ${workflowId} (${errorType})`;
      this.#emit("warn", "release_failed", message, { workflowId, workflow: name, attempt, errorType });
    }
  }

  #start(lease: Lease, workflow: AnyWorkflow): void {
    const run = new Run(this.#core, lease, this.#log, this.#executing, this.#app.telemetry);
    const { workflowId, attempt } = lease;
    const message = `run ${workflowId} started (attempt ${attempt})`;
    run.emit({ level: "debug", event: "run_started", message });
    const over = this.#execute(run, workflow)
      .catch((error: unknown) => {
        const text = `internal error finishing run ${workflowId}`;
        run.emit({ level: "error", event: "internal_error", message: text, error });
      })
      .finally(() => {
        run.end();
        run.recording.end();
        if (!this.#core.closed) this.#core.engine.end(lease);
        this.#running.delete(run);
        this.#changed = true;
        this.#wake();
      });
    this.#running.set(run, over);
  }

  async #execute(run: Run, workflow: AnyWorkflow): Promise<void> {
    type Result = { ok: true; value: unknown } | { ok: false; error: unknown };
    let result: Result | undefined;
    // Unless the end is stored: a lost lease or an error of the engine keep it.
    run.recording.ended("abandoned");
    const start = async (): Promise<unknown> => workflow.run(...inputOf(run.lease));
    const code = run.recording
      .within(() => scope.run({ branch: run.main }, start))
      .then(
        (value): Result => ({ ok: true, value }),
        (error: unknown): Result => ({ ok: false, error }),
      )
      .then(async (r) => {
        await run.drain(); // steps that nobody waited for (D184)
        result = r;
      });
    await Promise.race([code, run.interrupted]);

    if (run.interrupt?.kind === "continued") await nothingDropped(run);
    else if (!run.interrupt && result?.ok) await Promise.race([nothingDropped(run), run.interrupted]);
    // Why the run had to stop decides first, whatever its code returned.
    const { interrupt } = run;
    if (interrupt?.kind === "suspended") {
      const message = `run ${run.lease.workflowId} suspended`;
      run.recording.ended("suspended");
      return run.emit({ level: "debug", event: "run_suspended", message });
    }
    if (interrupt?.kind === "continued") {
      return this.#complete(run, undefined, interrupt.input, true);
    }
    if (interrupt?.kind === "abandoned") {
      if (interrupt.release) await this.#giveBack(run.lease);
      return;
    }
    if (interrupt) {
      const { type, message } = interrupt;
      const text = `run ${run.lease.workflowId} can't go on with this code: ${message}`;
      run.emit({ level: "warn", event: "run_diverged", message: text, error: message });
      return this.#complete(run, { type, message });
    }
    if (!result) throw new BelayError("the run ended without a result");
    if (!result.ok) return this.#complete(run, failureOf(result.error));
    let data: string;
    try {
      data = toJson(result.value, "the workflow's result");
    } catch (error) {
      return this.#complete(run, failureOf(error));
    }
    return this.#complete(run, undefined, data);
  }

  async #complete(
    run: Run,
    failure?: { type: string; message: string },
    data = "",
    continues = false,
  ): Promise<void> {
    const id = run.lease.workflowId;
    run.end(); // its code can't write any more
    const write = (ok: boolean, text: string): Promise<void> =>
      this.#core.call((engine) => engine.complete(run.lease, ok, text));
    try {
      try {
        if (continues) {
          await this.#core.call((engine) => engine.continueAsNew(run.lease, data));
        } else await write(!failure, failure ? JSON.stringify(failure) : data);
      } catch (error) {
        if (!(error instanceof PayloadTooLargeError)) throw error;
        failure = failureOf(error);
        await write(false, JSON.stringify(failure));
      }
    } catch (error) {
      if (error instanceof LeaseLostError || error instanceof NotFoundError) {
        const message = `lease lost before completing run ${id}; abandoned`;
        return run.emit({ level: "info", event: "lease_lost", message });
      }
      const storage = error instanceof StorageError;
      const text = failureOf(error).message;
      const event = storage ? "storage_error" : "engine_error";
      const message = `${storage ? "storage" : "engine"} error completing run ${id} (${text}); abandoned`;
      return run.emit({ level: storage ? "warn" : "error", event, message, error: text });
    }
    // Only now: before the commit it would be a claim, not a fact.
    if (failure) {
      const errorType = failure.type;
      run.recording.ended("failed", errorType);
      const message = `run ${id} failed (${errorType})`;
      run.emit({ level: "warn", event: "run_failed", message, errorType });
    } else if (continues) {
      const round = run.lease.round + 1;
      run.recording.ended("continued");
      const message = `run ${id} goes on in round ${round}`;
      run.emit({ level: "info", event: "run_continued", message, round });
    } else {
      run.recording.ended("completed");
      run.emit({ level: "info", event: "run_completed", message: `run ${id} completed` });
    }
  }

  /** Steps of dropped runs. They can't be recorded any more, but closing the
   * database or the process under them would be rude. */
  async #leftovers(): Promise<void> {
    if (this.#executing.size === 0) return;
    let timer: NodeJS.Timeout | undefined;
    const late = new Promise<void>((resolve) => {
      timer = setTimeout(resolve, LEFTOVERS_MS);
    });
    await Promise.race([Promise.allSettled(this.#executing), late]);
    clearTimeout(timer);
  }
}

/** The workflow returned: did it call every step of its history (G10)? A step
 * that the code no longer calls is never looked up, so nothing else notices.
 * Only the main line: a branch may have been given up earlier this time. */
async function nothingDropped(run: Run): Promise<void> {
  const called = run.main.steps;
  const { lease } = run;
  const id = lease.workflowId;
  // Not `run.call`: that one never settles if it fails.
  const found = await run.core.call((engine) => engine.recordedFrom(lease, called)).catch((e) => {
    if (!run.failed(e)) throw e;
    return null;
  });
  if (!found) return;
  const message =
    `workflow ${id} diverged: it returned after ${called} step(s), ` +
    `but its history has ${JSON.stringify(found.name)} at step ${found.index}`;
  run.stopWith({ kind: "failed", type: "DivergenceError", message });
}

function inputOf(lease: Lease): unknown[] {
  const text = lease.input;
  const input = (text === null ? {} : JSON.parse(text)) as { args?: unknown; kwargs?: object };
  const { args = [], kwargs = {} } = input ?? {};
  if (!Array.isArray(args)) throw new TypeError("the workflow's input has no list of arguments");
  if (Object.keys(kwargs).length > 0) {
    throw new TypeError("the workflow was started with keyword arguments, which only Python has");
  }
  return args as unknown[];
}
