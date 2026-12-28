// Steps and transaction steps (API.md sections 3 and 10).
import { NotInStepError, SqlError, StepError, failureOf, translate } from "./errors.ts";
import { fingerprint } from "./fingerprint.ts";
import { toJson } from "./json.ts";
import { type Core, type Recorded, type StepRef, type Transaction as NativeTransaction, native, translated } from "./native.ts";
import { type Branch, type Position, type Run, never, scope } from "./run.ts";
import { type SqlParams, type SqlResult, bindings, sqlResult } from "./sql.ts";
import type { Recording } from "./telemetry.ts";

/** When a failed step is tried again. */
export interface Retry {
  /** Tries in total, with the first. Default 3. */
  maxAttempts?: number;
  /** Before the second try; doubles after each. Default 1000. */
  initialBackoffMs?: number;
  /** Default 60000. */
  maxBackoffMs?: number;
}

export interface StepOptions {
  /** Without it a failure is final. */
  retry?: Retry;
  /** Fail the step after this time, and abort its `abortSignal()`. */
  timeoutMs?: number;
  /** Refuse a recorded result if the arguments have changed (G10). Default true. */
  checkArgs?: boolean;
}

export interface StepDef {
  readonly name: string;
  readonly retry: Required<Retry>;
  readonly timeoutMs: number | undefined;
  readonly checkArgs: boolean;
}

export function stepDef(name: string, options: StepOptions): StepDef {
  const { retry, timeoutMs, checkArgs = true } = options;
  return {
    name: checkName("step", name),
    retry: retry ? checkRetry(retry) : { maxAttempts: 1, initialBackoffMs: 0, maxBackoffMs: 0 },
    timeoutMs: timeoutMs === undefined ? undefined : checkMs("timeoutMs", timeoutMs, 1),
    checkArgs,
  };
}

function checkRetry(retry: Retry): Required<Retry> {
  const { maxAttempts = 3, initialBackoffMs = 1000 } = retry;
  const { maxBackoffMs = Math.max(60_000, initialBackoffMs) } = retry;
  checkCount("maxAttempts", maxAttempts);
  checkMs("initialBackoffMs", initialBackoffMs);
  checkMs("maxBackoffMs", maxBackoffMs);
  if (maxBackoffMs < initialBackoffMs) {
    throw new RangeError("maxBackoffMs must be at least initialBackoffMs");
  }
  return { maxAttempts, initialBackoffMs, maxBackoffMs };
}

export function checkMs(what: string, value: unknown, least = 0): number {
  if (typeof value !== "number") throw new TypeError(`${what} must be a number of milliseconds`);
  if (!Number.isFinite(value) || value < least) {
    throw new RangeError(`${what} must be a finite number >= ${least}`);
  }
  return Math.ceil(value); // never shorter than asked
}

export function checkCount(what: string, value: unknown, least = 1, most = 0xffff_ffff): number {
  if (typeof value !== "number") throw new TypeError(`${what} must be a number`);
  if (!Number.isInteger(value) || value < least || value > most) {
    throw new RangeError(`${what} must be a whole number from ${least} to ${most}`);
  }
  return value;
}

export function checkString(what: string, value: unknown): string {
  if (typeof value !== "string") throw new TypeError(`${what} must be a string`);
  return value;
}

export function checkName(kind: string, name: unknown): string {
  checkString(`${kind} name`, name);
  const text = name as string;
  const bytes = Buffer.byteLength(text);
  if (bytes < 1 || bytes > 255) throw new RangeError(`${kind} name must have 1 to 255 bytes`);
  if (/\p{Cc}/u.test(text)) {
    throw new RangeError(`${kind} name must not contain control characters`);
  }
  return text;
}

/** Throw it in a step that has nothing to return yet: the step is executed again
 * after `afterMs`. It is no failure and uses up no retries (API.md 18). */
export class NotYet extends Error {
  readonly afterMs: number;
  readonly timeoutMs: number | undefined;

  /** `timeoutMs`: how long the step may go on saying so, counted from the first
   * time; then it fails. */
  constructor(afterMs: number, options: { timeoutMs?: number } = {}) {
    super(`not yet; try again in ${afterMs} ms`);
    this.name = "NotYet";
    this.afterMs = checkMs("afterMs", afterMs);
    const { timeoutMs } = options;
    this.timeoutMs = timeoutMs === undefined ? undefined : checkMs("timeoutMs", timeoutMs);
  }
}

// ---------------------------------------------------------------------------

/** What code outside a workflow, or inside a step, gets: a plain call. */
async function plain<A extends unknown[], R>(fn: (...args: A) => R, args: A): Promise<Awaited<R>> {
  return await fn(...args);
}

export function callStep<A extends unknown[], R>(
  def: StepDef,
  fn: (...args: A) => R,
  args: A,
): Promise<Awaited<R>> {
  const current = scope.getStore();
  if (!current || current.step) return plain(fn, args);
  return recorded(def, current.branch, args, async (run, step) => {
    const outcome = await execute(def, current.branch, step, fn, args);
    if ("error" in outcome && outcome.error instanceof NotYet) return outcome.error;
    if ("error" in outcome) throw await reportFailure(run, def, step, outcome.error);
    // Not JSON: thrown into the workflow, and nothing is recorded.
    const data = toJson(outcome.value, `the result of step ${JSON.stringify(def.name)}`);
    await run.call((engine) => engine.recordStep(run.lease, step, data));
    return data;
  });
}

/** An operation that returns the recorded result, or calls `perform` for it.
 * If that returns a NotYet, `perform` is called again later. Usually the run is
 * suspended meanwhile, and a replay goes on from there. */
function recorded<R>(
  def: StepDef,
  branch: Branch,
  args: unknown[],
  perform: (run: Run, step: StepRef) => Promise<string | NotYet>,
): Promise<R> {
  const { run } = branch;
  return branch.operation(`step ${JSON.stringify(def.name)}`, async (op) => {
    // Both now, in the order of the calls, and before anyone can change the
    // arguments.
    const step = stepRef(branch.next(), def.name, def.checkArgs ? fingerprint(args) : undefined);
    const found = await run.call((engine) => engine.lookupStep(run.lease, step));
    if (found) return stepValue(run, def.name, found) as R;
    for (;;) {
      // Not before its time, if it has said "not yet" (G18).
      await op.until(step, true, async () => {
        const until = await run.call((engine) => engine.postponedUntil(run.lease, step));
        return until === null ? true : null;
      });
      if (run.stopping) {
        op.block(); // start nothing new; the run is handed back
        return never<R>();
      }
      const done = await perform(run, step);
      if (!(done instanceof NotYet)) return JSON.parse(done) as R;
      await reportNotYet(run, def, step, done);
    }
  });
}

export function stepRef(at: Position, name: string, print?: string): StepRef {
  return print === undefined ? { ...at, name } : { ...at, name, fingerprint: print };
}

function stepValue(run: Run, name: string, found: Recorded): unknown {
  if (found.encoding !== "json") {
    // The history has a sleep, say, where the code calls a step of that name.
    run.stopWith({
      kind: "failed",
      type: "DivergenceError",
      message: `the history has ${found.encoding} where the code calls step ${JSON.stringify(name)}`,
    });
    return never();
  }
  const value: unknown = JSON.parse(found.text);
  if (found.ok) return value;
  const { type, message } = value as { type: string; message: string };
  throw new StepError(name, type, message, found.attempts);
}

type Outcome = { value: unknown } | { error: unknown };

async function execute<A extends unknown[], R>(
  def: StepDef,
  branch: Branch,
  at: Position,
  fn: (...args: A) => R,
  args: A,
): Promise<Outcome> {
  const controller = new AbortController();
  const step = { at, signal: controller.signal };
  const recording = branch.run.telemetry.step(branch.run.lease, at, def.name);
  const call = recording.within(() => scope.run({ branch, step }, () => plain(fn, args)));
  const { executing } = branch.run;
  executing.add(call);
  call.then(
    () => executing.delete(call),
    () => executing.delete(call),
  );
  let timer: NodeJS.Timeout | undefined;
  try {
    if (def.timeoutMs === undefined) {
      const value = await call;
      recording.ended("ok");
      return { value };
    }
    const { timeoutMs, name } = def;
    const timeout = new Promise<never>((_, reject) => {
      timer = setTimeout(() => {
        const error = new Error(`step ${JSON.stringify(name)} timed out after ${timeoutMs} ms`);
        error.name = "TimeoutError";
        controller.abort(error);
        reject(error);
      }, timeoutMs);
    });
    const value = await Promise.race([call, timeout]);
    recording.ended("ok");
    return { value };
  } catch (error) {
    noteEnd(recording, error);
    return { error };
  } finally {
    recording.end();
    clearTimeout(timer);
  }
}

function noteEnd(recording: Recording, error: unknown): void {
  if (error instanceof NotYet) recording.ended("not_yet");
  else recording.ended("error", failureOf(error).type);
}

/** Store that the step is to be executed again later. Throws a StepError if it
 * has been saying so for too long. */
async function reportNotYet(run: Run, def: StepDef, step: StepRef, says: NotYet): Promise<void> {
  const { afterMs, timeoutMs } = says;
  const failure = {
    type: "WaitTimeoutError",
    message: timeoutMs === undefined ? "" : `the step still said "not yet" after ${timeoutMs} ms`,
  };
  const { untilMs, attempts } = await run.call((engine) =>
    engine.postponeStep(run.lease, step, afterMs, JSON.stringify(failure), timeoutMs),
  );
  const place = step.branch ? `${step.branch}/${step.index}` : String(step.index);
  const text = `step ${place} (${def.name}) of run ${run.lease.workflowId} says not yet`;
  const common = { step: place, stepName: def.name };
  if (attempts === undefined) {
    const wakeAtMs = untilMs;
    run.emit({ level: "debug", event: "step_not_yet", message: text, ...common, wakeAtMs });
    return;
  }
  run.emit({
    level: "info",
    event: "step_failed",
    message: `${text}; its time is over after ${attempts} tries`,
    ...common,
    errorType: failure.type,
    failures: attempts,
  });
  throw new StepError(def.name, failure.type, failure.message, attempts, { cause: says });
}

/** Report a failed try. Never settles if the step will be tried again. */
async function reportFailure(
  run: Run,
  def: StepDef,
  step: StepRef,
  error: unknown,
): Promise<StepError> {
  const { maxAttempts, initialBackoffMs, maxBackoffMs } = def.retry;
  const failure = failureOf(error);
  const text = JSON.stringify(failure);
  const { retry, failures, wakeAtMs } = await run.call((engine) =>
    engine.failStep(run.lease, step, text, maxAttempts, initialBackoffMs, maxBackoffMs),
  );
  const place = step.branch ? `${step.branch}/${step.index}` : String(step.index);
  const then = retry
    ? `failure ${failures}; it will be retried`
    : `giving up after ${failures} tries`;
  run.emit({
    level: "info",
    event: retry ? "step_retry" : "step_failed",
    message: `step ${place} (${def.name}) of run ${run.lease.workflowId} failed (${failure.type}), ${then}`,
    step: place,
    stepName: def.name,
    errorType: failure.type,
    failures,
    ...(retry ? { wakeAtMs } : {}),
  });
  if (retry) {
    run.stopWith({ kind: "suspended" }); // the engine took the lease back
    return never();
  }
  return new StepError(def.name, failure.type, failure.message, failures, { cause: error });
}

// ---------------------------------------------------------------------------
// Transactions

/** An open write transaction. Its statements block the event loop. */
export class Transaction {
  readonly #native: NativeTransaction;
  readonly #failed: (error: unknown) => void;

  /** @internal */
  constructor(transaction: NativeTransaction, failed: (error: unknown) => void = () => {}) {
    this.#native = transaction;
    this.#failed = failed;
  }

  /** Run one SQL statement. */
  execute(sql: string, params: SqlParams = []): SqlResult {
    const { values, names } = bindings(params);
    try {
      return sqlResult(this.#native.execute(checkString("sql", sql), values, names));
    } catch (e) {
      const error = translate(e);
      this.#failed(error);
      throw error;
    }
  }
}

/** Run the function; its result must not be a promise (D174). */
function inTransaction<R>(name: string, call: () => R): R {
  const result = call();
  if (typeof (result as { then?: unknown } | null | undefined)?.then === "function") {
    void Promise.resolve(result).catch(() => {});
    throw new TypeError(
      `${name} returned a promise. The function of a transaction must not be async: while it ` +
        "waits for something else, nobody can write to the database",
    );
  }
  return result;
}

export async function transact<R>(
  core: Core,
  name: string,
  fn: (tx: Transaction) => R,
): Promise<R> {
  const tx = await core.call((engine) => engine.beginTransaction());
  try {
    const result = inTransaction(name, () => fn(new Transaction(tx)));
    await core.call(() => tx.commit("null"));
    return result;
  } finally {
    tx.rollback(); // does nothing after a commit
  }
}

export function callTransactionStep<A extends unknown[], R>(
  def: StepDef,
  core: Core,
  fn: (tx: Transaction, ...args: A) => R,
  args: A,
): Promise<R> {
  const name = `transaction step ${JSON.stringify(def.name)}`;
  const current = scope.getStore();
  if (!current || current.step) return transact(core, name, (tx) => fn(tx, ...args));
  const { branch } = current;
  return recorded(def, branch, args, async (run, step) => {
    const tx = await run.call((engine) => engine.beginStep(run.lease, step));
    let error: unknown;
    // Until after the commit, which can fail as well.
    const recording = run.telemetry.step(run.lease, step, def.name);
    try {
      // For a storage error the run is given up, even if the code catches it.
      const open = new Transaction(tx, (e) => void run.failed(e));
      const inStep = { branch, step: { at: step, signal: new AbortController().signal } };
      let result: { value: R } | undefined;
      try {
        result = { value: recording.within(() => scope.run(inStep, () => fn(open, ...args))) };
      } catch (e) {
        error = e;
        noteEnd(recording, e);
      }
      if (run.dead) return await never<string>();
      if (result) {
        const { value } = result;
        let data: string;
        try {
          data = toJson(
            inTransaction(name, () => value),
            `the result of ${name}`,
          );
        } catch (e) {
          recording.ended("error", failureOf(e).type);
          throw e;
        }
        try {
          await run.call(() => tx.commit(data));
          recording.ended("ok");
          return data;
        } catch (e) {
          if (!(e instanceof SqlError)) throw e;
          error = e; // a deferred constraint, or the time is over
          recording.ended("error", failureOf(e).type);
        }
      }
    } finally {
      // Before the failure is reported, which is a write of its own.
      tx.rollback();
      recording.end();
    }
    if (error instanceof NotYet) return error;
    throw await reportFailure(run, def, step, error);
  });
}

// ---------------------------------------------------------------------------
// In steps

function currentStep(what: string): { at: Position; signal: AbortSignal; run: Run } {
  const current = scope.getStore();
  if (!current?.step) throw new NotInStepError(`${what} can only be called inside a running step`);
  return { ...current.step, run: current.branch.run };
}

/** A key that is the same whenever this step of this run is tried again (G4). */
export function idempotencyKey(): string {
  const { at, run } = currentStep("idempotencyKey");
  return translated(() => native.idempotencyKey(run.lease.workflowId, run.lease.round, at.branch, at.index));
}

/** Aborted when the step's `timeoutMs` is over. Pass it to `fetch` and the like. */
export function abortSignal(): AbortSignal {
  return currentStep("abortSignal").signal;
}
