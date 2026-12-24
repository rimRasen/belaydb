// Steps and transaction steps (API.md sections 3 and 10).
import { NotInStepError, SqlError, StepError, failureOf, translate } from "./errors.ts";
import { fingerprint } from "./fingerprint.ts";
import { toJson } from "./json.ts";
import { type Core, type Recorded, type StepRef, type Transaction as NativeTransaction, native, translated } from "./native.ts";
import { type Branch, type Operation, type Position, type Run, never, scope } from "./run.ts";
import { type SqlParams, type SqlResult, bindings, sqlResult } from "./sql.ts";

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
  return recorded(def, current.branch, args, async (run, step, op) => {
    void op;
    const outcome = await execute(def, current.branch, step, fn, args);
    if ("error" in outcome) throw await reportFailure(run, def, step, outcome.error);
    // Not JSON: thrown into the workflow, and nothing is recorded.
    const data = toJson(outcome.value, `the result of step ${JSON.stringify(def.name)}`);
    await run.call((engine) => engine.recordStep(run.lease, step, data));
    return data;
  });
}

/** An operation that returns the recorded result, or calls `perform` for it. */
function recorded<R>(
  def: StepDef,
  branch: Branch,
  args: unknown[],
  perform: (run: Run, step: StepRef, op: Operation) => Promise<string>,
): Promise<R> {
  const { run } = branch;
  return branch.operation(`step ${JSON.stringify(def.name)}`, async (op) => {
    // Both now, in the order of the calls, and before anyone can change the
    // arguments.
    const step = stepRef(branch.next(), def.name, def.checkArgs ? fingerprint(args) : undefined);
    const found = await run.call((engine) => engine.lookupStep(run.lease, step));
    if (found) return stepValue(run, def.name, found) as R;
    if (run.stopping) {
      op.block(); // start nothing new; the run is handed back
      return never<R>();
    }
    return JSON.parse(await perform(run, step, op)) as R;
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
    recording.ended("error", failureOf(error).type);
    return { error };
  } finally {
    recording.end();
    clearTimeout(timer);
  }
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
        recording.ended("error", failureOf(e).type);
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
