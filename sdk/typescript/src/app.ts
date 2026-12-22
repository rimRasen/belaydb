// The App (API.md sections 2 to 6 and 10).
import { randomUUID } from "node:crypto";

import {
  BelayError,
  WaitTimeoutError,
  WorkflowCancelledError,
  WorkflowConflictError,
  WorkflowFailedError,
} from "./errors.ts";
import { toJson } from "./json.ts";
import { type Logger, defaultLogger, safely } from "./log.ts";
import { Core, type ManualClock, type RunInfo } from "./native.ts";
import { notFound, scope } from "./run.ts";
import { type SqlParams, type SqlResult, bindings, sqlResult } from "./sql.ts";
import {
  type StepOptions,
  type Transaction,
  callStep,
  callTransactionStep,
  checkCount,
  checkMs,
  checkName,
  checkString,
  stepDef,
  transact,
} from "./steps.ts";
import { OpenTelemetry, type OpenTelemetryApi, Telemetry } from "./telemetry.ts";
import { type SendOptions, decode, failureIn, payloadOf } from "./waits.ts";
import { Worker, type WorkerOptions } from "./worker.ts";

export interface AppOptions {
  /** How long a crashed worker's runs stay with it. Default 30000. */
  leaseMs?: number;
  /** "normal" is faster, but a power cut can undo the last moments. Default "full". */
  synchronous?: "full" | "normal";
  /** For tests. */
  clock?: ManualClock;
  /** Fail a run after so many lost workers in a row. Default 20. */
  maxRecoveries?: number;
  /** Largest argument list, result or message. Default 2 MiB. */
  maxPayloadBytes?: number;
  /** Longest time a transaction may take between its statements. Default 4000. */
  transactionTimeoutMs?: number;
  /** Workers delete completed and cancelled runs after this time. Default: never. */
  retentionMs?: number;
  /** Spans and metrics: `import * as otel from "@opentelemetry/api"`. Default: none. */
  telemetry?: OpenTelemetryApi;
  /** Default: warnings and errors go to stderr. */
  log?: Logger;
}

/** A workflow. Called directly it is a plain function. */
export interface Workflow<A extends unknown[] = unknown[], R = unknown> {
  (...args: A): Promise<R>;
  readonly workflowName: string;
}

export type Step<A extends unknown[], R> = (...args: A) => Promise<R>;

export interface AnyWorkflow {
  run(...args: unknown[]): unknown;
}

export interface StartOptions {
  /** Starting twice with the same id starts one run. Default: a new id. */
  workflowId?: string;
  queue?: string;
}

export interface QueueOptions {
  maxRunning?: number;
  rate?: { limit: number; periodMs: number };
}

export interface ScheduleOptions {
  /** IANA name of the time zone whose clocks count. Default "UTC". */
  timezone?: string;
  queue?: string;
  /** Leave a time out if it could not be started for so long. Default: start
   * it however late it is. */
  maxDelayMs?: number;
}

export interface ScheduleInfo {
  name: string;
  workflow: string;
  cron: string;
  timezone: string;
  queue?: string;
  maxDelayMs?: number;
  /** The next planned time. */
  nextAt: Date;
  /** The planned time of the last run it started. */
  lastAt?: Date;
}

export interface PruneOptions {
  /** Only runs that finished at least this long ago. */
  olderThanMs: number;
  /** Also failed runs, which can't be retried afterwards. Default false. */
  failed?: boolean;
}

export type WorkflowStatus = "pending" | "completed" | "failed" | "cancelled";

export interface StepRecord {
  /** The parallel branch; "" is the main line. */
  branch: string;
  index: number;
  name: string;
  ok: boolean;
  value: unknown;
}

const MIB = 1024 * 1024;

export class App {
  readonly #core: Core;
  readonly #log: Logger;
  readonly #workflows = new Map<string, AnyWorkflow>();
  readonly #workers = new Map<Worker, Promise<void>>();
  /** @internal */
  readonly telemetry: Telemetry;
  /** @internal */
  readonly retentionMs: number | undefined;
  /** @internal Runs of workflows that this App doesn't define. */
  readonly skipped = { names: new Set<string>(), runs: new Set<string>() };

  /** Opens the file, or creates it. */
  constructor(path: string, options: AppOptions = {}) {
    const { synchronous = "full", clock, retentionMs } = options;
    if (retentionMs !== undefined) checkMs("retentionMs", retentionMs, 1);
    this.retentionMs = retentionMs;
    this.#log = safely(options.log ?? defaultLogger);
    this.telemetry =
      options.telemetry === undefined
        ? new Telemetry()
        : new OpenTelemetry(options.telemetry, this.#log);
    this.#core = new Core(
      checkString("path", path),
      {
        synchronous,
        leaseMs: checkMs("leaseMs", options.leaseMs ?? 30_000, 1),
        maxRecoveries: checkCount("maxRecoveries", options.maxRecoveries ?? 20, 0),
        maxPayloadBytes: checkCount(
          "maxPayloadBytes",
          options.maxPayloadBytes ?? 2 * MIB,
          MIB / 8, // room for a cut-off error message
          1_000_000_000,
        ),
        maxTransactionMs: checkMs("transactionTimeoutMs", options.transactionTimeoutMs ?? 4000, 1),
      },
      clock,
    );
    for (const message of this.#core.engine.warnings) {
      this.#log({ level: "warn", event: "durability_warning", message });
    }
  }

  /** Stop this App's workers, then close the file. */
  async close(): Promise<void> {
    if (scope.getStore()) {
      throw new BelayError("app.close() in a workflow or a step would wait for itself");
    }
    if (this.#core.closed) return;
    for (const worker of this.#workers.keys()) worker.stop();
    await Promise.allSettled(this.#workers.values());
    if (this.#core.closed) return;
    this.#core.closed = true;
    await this.#core.engine.close();
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }

  // --- definitions

  /** Define a workflow. The name is stored with its runs: keep it. */
  workflow<A extends unknown[], R>(
    name: string,
    fn: (...args: A) => R,
  ): Workflow<A, Awaited<R>> {
    checkName("workflow", name);
    checkFunction("app.workflow", fn);
    if (this.#workflows.has(name)) {
      throw new BelayError(`a workflow named ${JSON.stringify(name)} is already defined in this App`);
    }
    this.#workflows.set(name, { run: fn as unknown as AnyWorkflow["run"] });
    const direct = async (...args: A): Promise<Awaited<R>> => await fn(...args);
    return Object.assign(direct, { workflowName: name });
  }

  /** Define a step: its result is recorded once it has finished. */
  step<A extends unknown[], R>(
    name: string,
    fn: (...args: A) => R,
    options: StepOptions = {},
  ): Step<A, Awaited<R>> {
    const def = stepDef(name, options);
    checkFunction("app.step", fn);
    return (...args) => callStep(def, fn, args);
  }

  /** Define a step whose SQL and result are committed together (G5). */
  transactionStep<A extends unknown[], R>(
    name: string,
    fn: (tx: Transaction, ...args: A) => R,
    options: Omit<StepOptions, "timeoutMs"> = {},
  ): Step<A, R> {
    const def = stepDef(name, options);
    checkFunction("app.transactionStep", fn);
    return (...args) => callTransactionStep(def, this.#core, fn, args);
  }

  /** @internal */
  workflowNamed(name: string): AnyWorkflow | undefined {
    return this.#workflows.get(name);
  }

  // --- the user's own SQL

  /** A write transaction outside workflow code. An error undoes everything. */
  async transaction<R>(fn: (tx: Transaction) => R): Promise<R> {
    refuseInWorkflow("app.transaction", "it would run again on every replay");
    checkFunction("app.transaction", fn);
    return transact(this.#core, "app.transaction", fn);
  }

  /** One statement that only reads. */
  async query(sql: string, params: SqlParams = []): Promise<SqlResult> {
    refuseInWorkflow("app.query", "a replay could read something else");
    const { values, names } = bindings(params);
    checkString("sql", sql);
    return sqlResult(await this.#core.call((engine) => engine.query(sql, values, names)));
  }

  // --- runs

  /** Start a run. It is stored when the promise resolves. */
  async start<A extends unknown[], R>(
    workflow: Workflow<A, R>,
    args: NoInfer<A>,
    options: StartOptions = {},
  ): Promise<WorkflowHandle<R>> {
    refuseInWorkflow("app.start", "use startChild in workflow code");
    const name = checkString("the workflow's name", workflow?.workflowName);
    const { workflowId = randomUUID(), queue } = options;
    checkString("workflowId", workflowId);
    if (queue !== undefined) checkString("queue", queue);
    const input = payloadOf(args);
    const found = await this.#core.call((engine) =>
      engine.startWorkflow(workflowId, name, input, queue),
    );
    if (!found.started && found.name !== name) {
      const [id, existing, wanted] = [workflowId, found.name, name].map((s) => JSON.stringify(s));
      throw new WorkflowConflictError(
        workflowId,
        `workflow id ${id} already belongs to workflow ${existing}, not ${wanted}`,
      );
    }
    if (!found.started && !found.sameInput) {
      const message = `workflow ${JSON.stringify(workflowId)} was already started with different input; the new input is ignored`;
      this.#log({ level: "warn", event: "input_mismatch", message, workflowId, workflow: name });
    }
    return this.handle<R>(workflowId);
  }

  /** A run by its id. Doesn't check that it exists. */
  handle<R = unknown>(workflowId: string): WorkflowHandle<R> {
    return new WorkflowHandle<R>(this, this.#core, checkString("workflowId", workflowId));
  }

  /** Send a run a message. False if its key was known. */
  async send(workflowId: string, value: unknown, options: SendOptions = {}): Promise<boolean> {
    refuseInWorkflow("app.send", "it would send again on every replay; use send");
    const { topic = "default", idempotencyKey } = options;
    checkString("workflowId", workflowId);
    checkString("topic", topic);
    if (idempotencyKey !== undefined) checkString("idempotencyKey", idempotencyKey);
    const body = toJson(value, "the message");
    return this.#core.call((engine) => engine.send(workflowId, topic, body, idempotencyKey));
  }

  /** Create a queue, or replace its limits. */
  async queue(name: string, options: QueueOptions = {}): Promise<void> {
    checkName("queue", name);
    const { maxRunning, rate } = options;
    if (maxRunning !== undefined) checkCount("maxRunning", maxRunning);
    const limits = rate && {
      limit: checkCount("rate.limit", rate.limit),
      periodMs: checkMs("rate.periodMs", rate.periodMs, 1),
    };
    await this.#core.call((engine) => engine.setQueue(name, maxRunning, limits));
  }

  /** Start a workflow at the times of a cron expression. Creates the schedule
   * `name` or replaces it. It is stored in the database: leaving out this call
   * later does not end it, `unschedule` does. */
  async schedule<A extends unknown[], R>(
    name: string,
    cron: string,
    workflow: Workflow<A, R>,
    args: NoInfer<A>,
    options: ScheduleOptions = {},
  ): Promise<void> {
    refuseInWorkflow("app.schedule", "it would be defined again on every replay");
    checkName("schedule", name);
    checkString("cron", cron);
    const target = checkString("the workflow's name", workflow?.workflowName);
    const { timezone = "UTC", queue, maxDelayMs } = options;
    checkString("timezone", timezone);
    if (queue !== undefined) checkString("queue", queue);
    if (maxDelayMs !== undefined) checkMs("maxDelayMs", maxDelayMs, 1);
    const input = payloadOf(args);
    await this.#core.call((engine) =>
      engine.setSchedule(name, cron, target, input, timezone, queue, maxDelayMs),
    );
  }

  /** Delete a schedule. Its runs stay. False if there is none of this name. */
  async unschedule(name: string): Promise<boolean> {
    refuseInWorkflow("app.unschedule", "a replay would do it again");
    checkName("schedule", name);
    return this.#core.call((engine) => engine.removeSchedule(name));
  }

  /** All schedules in the database, by name. */
  async schedules(): Promise<ScheduleInfo[]> {
    refuseInWorkflow("app.schedules", "a replay could read something else");
    const rows = await this.#core.call((engine) => engine.schedules());
    return rows.map(({ nextAtMs, lastAtMs, ...rest }) => ({
      ...rest,
      nextAt: new Date(nextAtMs),
      ...(lastAtMs === undefined ? {} : { lastAt: new Date(lastAtMs) }),
    }));
  }

  /** Delete runs that finished at least so long ago. Returns how many. This
   * can't be undone. */
  async prune(options: PruneOptions): Promise<number> {
    refuseInWorkflow("app.prune", "it would delete again on every replay");
    const olderThanMs = checkMs("olderThanMs", options?.olderThanMs);
    const { failed = false } = options;
    if (typeof failed !== "boolean") throw new TypeError("failed must be a boolean");
    for (let deleted = 0; ; ) {
      const { runs, more } = await this.#core.call((engine) => engine.prune(olderThanMs, failed));
      deleted += runs;
      if (!more) return deleted;
    }
  }

  /** Execute runs until `signal` is aborted or the App is closed. */
  async runWorker(options: WorkerOptions = {}): Promise<void> {
    refuseInWorkflow("app.runWorker", "a worker executes the workflow");
    if (this.#core.closed) throw new BelayError("this App is closed");
    const { signal } = options;
    const worker = new Worker(this, this.#core, this.#log, options);
    const stop = (): void => worker.stop();
    if (signal?.aborted) return;
    signal?.addEventListener("abort", stop, { once: true });
    const work = worker.work();
    this.#workers.set(worker, work);
    try {
      await work;
    } finally {
      this.#workers.delete(worker);
      signal?.removeEventListener("abort", stop);
    }
  }
}

function checkFunction(what: string, fn: unknown): void {
  if (typeof fn !== "function") throw new TypeError(`${what} needs a function`);
}

function refuseInWorkflow(what: string, why: string): void {
  const current = scope.getStore();
  if (current && !current.step) {
    throw new BelayError(`${what} can't be used in workflow code, only in a step: ${why}`);
  }
}

export interface ResultOptions {
  /** Throw a WaitTimeoutError after this time. Without it, wait for ever. */
  timeoutMs?: number;
  /** How often to look. Default 100. */
  pollIntervalMs?: number;
}

/** One run, by its id. */
export class WorkflowHandle<R = unknown> {
  readonly workflowId: string;
  readonly #app: App;
  readonly #core: Core;

  /** @internal */
  constructor(app: App, core: Core, workflowId: string) {
    this.workflowId = workflowId;
    this.#app = app;
    this.#core = core;
  }

  async #info(): Promise<RunInfo> {
    const info = await this.#core.call((engine) => engine.get(this.workflowId));
    if (!info) throw notFound(this.workflowId);
    return info;
  }

  async status(): Promise<WorkflowStatus> {
    return (await this.#info()).status as WorkflowStatus;
  }

  /** Wait for the end of the run. Throws if it failed or was cancelled. */
  async result(options: ResultOptions = {}): Promise<R> {
    refuseInWorkflow("handle.result", "use startChild and its handle");
    const pollMs = checkMs("pollIntervalMs", options.pollIntervalMs ?? 100, 1);
    const { timeoutMs } = options;
    if (timeoutMs !== undefined) checkMs("timeoutMs", timeoutMs);
    const end = timeoutMs === undefined ? Infinity : performance.now() + timeoutMs;
    for (;;) {
      const { status, outcome } = await this.#info();
      if (status === "cancelled") throw new WorkflowCancelledError(this.workflowId);
      if (status !== "pending" && outcome) {
        const value = decode(outcome);
        if (status === "completed") return value as R;
        const { type, message } = failureIn(value);
        throw new WorkflowFailedError(type, message, this.workflowId);
      }
      const left = end - performance.now();
      if (left <= 0) {
        const id = JSON.stringify(this.workflowId);
        throw new WaitTimeoutError(`workflow ${id} not finished after ${timeoutMs} ms`);
      }
      await new Promise((resolve) => setTimeout(resolve, Math.min(pollMs, left)));
    }
  }

  send(value: unknown, options: SendOptions = {}): Promise<boolean> {
    return this.#app.send(this.workflowId, value, options);
  }

  /** Cancel the run and its unfinished children. */
  async cancel(): Promise<void> {
    await this.#core.call((engine) => engine.cancel(this.workflowId));
  }

  /** Run a failed run again from where it failed. */
  async retry(): Promise<void> {
    await this.#core.call((engine) => engine.retryFailed(this.workflowId));
  }

  /** The recorded steps. */
  async history(): Promise<StepRecord[]> {
    await this.#info();
    const steps = await this.#core.call((engine) => engine.history(this.workflowId));
    return steps.map(({ branch, index, name, outcome }) => {
      const value = decode(outcome);
      const { ok } = outcome;
      return { branch, index, name, ok, value: ok ? value : failureIn(value) };
    });
  }
}
