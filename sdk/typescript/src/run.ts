// One run being executed: its branches, its operations, and when it is
// suspended (API.md sections 3, 5, 7; DECISIONS D170, D171, D182).
//
// Workflow code calls operations: steps, sleeps, `recv` and so on. An
// operation that must not go on, because the run is suspended or lost, never
// settles. The worker races the workflow against `interrupted`, drops it, and
// the garbage collector frees it. There is nothing for user code to catch.
import { AsyncLocalStorage } from "node:async_hooks";

import {
  DatabaseReplacedError,
  DivergenceError,
  LeaseLostError,
  NotFoundError,
  NotInWorkflowError,
  PayloadTooLargeError,
  SqlError,
  StorageError,
} from "./errors.ts";
import type { LogEntry, Logger } from "./log.ts";
import type { Core, Engine, Lease, Recorded, StepRef } from "./native.ts";
import { type Recording, Telemetry } from "./telemetry.ts";

export interface Position {
  readonly branch: string;
  readonly index: number;
}

/** What code is running, as it follows the promises. */
export interface Scope {
  readonly branch: Branch;
  /** Set while a step's function runs: then calls are plain calls. */
  readonly step?: { readonly at: Position; readonly signal: AbortSignal };
}

export const scope = new AsyncLocalStorage<Scope>();

/** The branch of the workflow code that calls `what`. */
export function workflowBranch(what: string): Branch {
  const current = scope.getStore();
  if (!current) throw new NotInWorkflowError(`${what} can only be called in a running workflow`);
  if (current.step) throw new NotInWorkflowError(`${what} cannot be called inside a step`);
  return current.branch;
}

/** Why the worker stops executing a run. */
export type Interrupt =
  /** It gave its lease back and waits. */
  | { readonly kind: "suspended" }
  /** This round is over; the next one begins with this input. */
  | { readonly kind: "continued"; readonly input: string }
  /** Another worker owns it, storage failed, or the worker stops. */
  | { readonly kind: "abandoned"; readonly release: boolean }
  /** It can't go on with this code. */
  | { readonly kind: "failed"; readonly type: string; readonly message: string };

const PRIORITY = { suspended: 0, continued: 0, abandoned: 1, failed: 2 };

/** A promise that never settles. */
export function never<T>(): Promise<T> {
  return new Promise<T>(() => {});
}

// How long a wait goes without asking the engine again while the run can't be
// suspended: from the first number, doubling, to the second.
const FIRST_PAUSE_MS = 10;
const LONGEST_PAUSE_MS = 1000;
// A run with a sleep is suspended after this time without progress, even if a
// branch is blocked by something that belaydb can't see, like a semaphore.
const IDLE_MS = 1000;

interface Wait {
  readonly at: Position;
  readonly isSleep: boolean;
  wake(): void;
}

export class Run {
  readonly core: Core;
  readonly lease: Lease;
  readonly main: Branch;
  readonly log: Logger;
  /** Resolves when the run has to stop. */
  readonly interrupted: Promise<void>;
  interrupt: Interrupt | undefined;
  /** The worker's: step functions that are running, also of dropped runs. */
  readonly executing: Set<Promise<unknown>>;
  readonly telemetry: Telemetry;
  /** Of this execution. */
  readonly recording: Recording;

  readonly #branches = new Set<Branch>();
  readonly #waits = new Set<Wait>();
  /** Operations that are getting on: neither waiting nor a `parallel`. */
  #busy = 0;
  #parking = false;
  #stopping = false;
  #ended = false;
  #drained: (() => void) | undefined;
  #poked = false;
  #lastProgress = performance.now();
  #idleTimer: NodeJS.Timeout | undefined;
  #stop!: () => void;

  constructor(
    core: Core,
    lease: Lease,
    log: Logger,
    executing: Set<Promise<unknown>>,
    telemetry = new Telemetry(),
  ) {
    this.telemetry = telemetry;
    this.recording = telemetry.run(lease);
    this.executing = executing;
    this.core = core;
    this.lease = lease;
    this.log = log;
    this.interrupted = new Promise((resolve) => {
      this.#stop = resolve;
    });
    this.main = new Branch(this, "");
    this.#branches.add(this.main);
  }

  get dead(): boolean {
    return this.#ended || this.interrupt !== undefined;
  }

  emit(entry: LogEntry): void {
    const { workflowId, name, attempt, owner } = this.lease;
    this.log({ workflowId, workflow: name, attempt, workerId: owner, ...entry });
  }

  /** Stop executing the run. The most serious reason wins. */
  stopWith(interrupt: Interrupt): void {
    if (this.#ended) return;
    if (!this.interrupt || PRIORITY[interrupt.kind] > PRIORITY[this.interrupt.kind]) {
      this.interrupt = interrupt;
    }
    this.#forgetWaits();
    this.#stop();
  }

  /** Nothing of the run's code counts any more. */
  end(): void {
    this.#ended = true;
    this.#forgetWaits();
  }

  #forgetWaits(): void {
    clearTimeout(this.#idleTimer);
    for (const wait of this.#waits) wait.wake(); // clears its timer
  }

  /** An engine call for workflow code. If the run must stop, it never settles:
   * all rules about errors are here. */
  async call<T>(f: (engine: Engine) => Promise<T>): Promise<T> {
    if (this.lease.lost && !this.dead) this.#leaseLost();
    if (this.dead) return never();
    try {
      return await this.core.call(f);
    } catch (error) {
      if (this.failed(error)) return never();
      throw error;
    }
  }

  /** Handle an error of the engine. False if it is the workflow's own. */
  failed(error: unknown): boolean {
    if (this.dead) return true;
    // Not found: another worker finished the run and it was pruned since.
    if (error instanceof LeaseLostError || error instanceof NotFoundError) {
      this.#leaseLost();
      return true;
    }
    if (error instanceof DivergenceError) {
      this.stopWith({ kind: "failed", type: "DivergenceError", message: error.message });
      return true;
    }
    if (
      error instanceof PayloadTooLargeError ||
      error instanceof SqlError ||
      error instanceof RangeError || // an argument that the engine refuses
      error instanceof TypeError
    ) {
      return false;
    }
    const id = this.lease.workflowId;
    const text = error instanceof Error ? error.message : String(error);
    const storage = error instanceof StorageError;
    this.emit({
      level: storage && !(error instanceof DatabaseReplacedError) ? "warn" : "error",
      event: storage ? "storage_error" : "engine_error",
      message: `${storage ? "storage" : "engine"} error in run ${id} (${text}); abandoning it until its lease expires`,
      error: text,
    });
    this.stopWith({ kind: "abandoned", release: false });
    return true;
  }

  #leaseLost(): void {
    const message = `lease lost; abandoning run ${this.lease.workflowId}`;
    this.emit({ level: "info", event: "lease_lost", message });
    this.stopWith({ kind: "abandoned", release: false });
  }

  // --- what the run is doing

  addBranch(branch: Branch): void {
    this.#branches.add(branch);
  }

  removeBranch(branch: Branch): void {
    this.#branches.delete(branch);
    this.poke();
  }

  busier(by: 1 | -1): void {
    this.#busy += by;
    if (by < 0) this.poke();
  }

  progress(): void {
    this.#lastProgress = performance.now();
  }

  /** The worker is stopping: hand the run back as soon as no step is running. */
  stop(): void {
    this.#stopping = true;
    this.poke();
  }

  get stopping(): boolean {
    return this.#stopping;
  }

  /** The workflow's function is over. Resolves when no operation is running. */
  drain(): Promise<void> {
    return new Promise((resolve) => {
      this.#drained = resolve;
      this.poke();
    });
  }

  /** Look at the state of the run once the code that is running now has come
   * to a halt. */
  poke(): void {
    if (this.#poked) return;
    this.#poked = true;
    setImmediate(() => {
      this.#poked = false;
      this.#look();
    });
  }

  #look(): void {
    if (this.dead || this.#parking || this.#busy > 0) return;
    if (this.#drained) return this.#drained();
    if (this.#stopping) return this.stopWith({ kind: "abandoned", release: true });
    if (this.#waits.size === 0) return; // the workflow's own code is running
    if ([...this.#branches].every((branch) => branch.open > 0)) return void this.#park();
    if (![...this.#waits].some((wait) => wait.isSleep)) return;
    const left = this.#lastProgress + IDLE_MS - performance.now();
    if (left <= 0) return void this.#park();
    clearTimeout(this.#idleTimer);
    this.#idleTimer = setTimeout(() => this.#look(), left);
  }

  /** Suspend the run, unless something that it waits for has arrived. */
  async #park(): Promise<void> {
    // Until the engine has answered, no wait may leave the list: what it
    // waits for would wake nobody (D157).
    this.#parking = true;
    const steps = [...this.#waits].map(({ at }) => ({ branch: at.branch, index: at.index }));
    const parked = await this.call((engine) => engine.park(this.lease, steps));
    this.#parking = false;
    if (parked) return this.stopWith({ kind: "suspended" });
    for (const wait of this.#waits) wait.wake();
  }

  /** Wait until it is time to ask the engine again. */
  waitFor(op: Operation, at: Position, isSleep: boolean, pauseMs: number): Promise<void> {
    return new Promise((resolve) => {
      let timer: NodeJS.Timeout | undefined;
      const wait: Wait = {
        at,
        isSleep,
        wake: () => {
          clearTimeout(timer);
          this.#waits.delete(wait);
          if (this.dead) return; // never settles
          op.unblock();
          resolve();
        },
      };
      const onTime = (): void => {
        if (this.#parking) timer = setTimeout(onTime, FIRST_PAUSE_MS);
        else wait.wake();
      };
      timer = setTimeout(onTime, pauseMs);
      this.#waits.add(wait);
      op.block();
    });
  }
}

/** One sequential line of a run's code, which numbers its own steps.
 *
 * Parallel branches finish in any order, so a counter for the whole run would
 * number their steps differently on a replay and hand one the other's results
 * (D101). A branch gets its own number when it is created, which the parent's
 * code does in a fixed order. */
export class Branch {
  readonly run: Run;
  readonly path: string;
  /** Operations called and not yet settled. */
  open = 0;
  /** Steps called so far. */
  steps = 0;
  #children = 0;
  #sameTurn = false;
  readonly #ready: (() => void)[] = [];
  #settling = false;

  constructor(run: Run, path: string) {
    this.run = run;
    this.path = path;
  }

  child(): Branch {
    const n = this.#children++;
    return new Branch(this.run, this.path ? `${this.path}.${n}` : String(n));
  }

  /** The number of the next child. */
  get children(): number {
    return this.#children;
  }

  /** Only in the synchronous part of an operation, so in the order of calls. */
  next(): Position {
    return { branch: this.path, index: this.steps++ };
  }

  /** Execute one operation of workflow code. */
  operation<T>(what: string, work: (op: Operation) => Promise<T>): Promise<T> {
    if (this.run.dead) return never();
    if (this.open > 0 && !this.#sameTurn) {
      // Not an exception: which branch would get it depends on timing, and
      // the code could catch it.
      const message =
        `${what} was called while another step of the same branch was running, so the order of ` +
        "the steps would depend on timing. Give each branch its own function: " +
        "await parallel([() => first(), () => second()])";
      this.run.stopWith({ kind: "failed", type: "ParallelStepsError", message });
      return never();
    }
    if (this.open === 0) {
      this.#sameTurn = true;
      queueMicrotask(() => {
        this.#sameTurn = false;
      });
    }
    this.open++;
    this.run.busier(1);
    const promise = new Promise<T>((resolve, reject) => {
      work(new Operation(this.run)).then(
        (value) => this.#settle(() => resolve(value)),
        (error: unknown) => this.#settle(() => reject(error as Error)),
      );
    });
    // A forgotten `await` must not end the process. Whoever does await the
    // promise still gets the error.
    promise.catch(() => {});
    return promise;
  }

  /** One at a time, with a turn of the event loop in between, as long as
   * others are open. So the code after each sees that they are (D182). */
  #settle(settle: () => void): void {
    this.#ready.push(settle);
    if (!this.#settling) this.#settleNext();
  }

  #settleNext(): void {
    const settle = this.#ready.shift();
    if (settle && !this.run.dead) {
      this.open--;
      this.run.progress();
      this.run.busier(-1);
      settle();
    }
    this.#settling = settle !== undefined && this.open > 0;
    if (this.#settling) setImmediate(() => this.#settleNext());
  }
}

/** The state of one operation, for the decision when a run is suspended. */
export class Operation {
  readonly #run: Run;

  constructor(run: Run) {
    this.#run = run;
  }

  /** From now on it only waits. */
  block(): void {
    this.#run.busier(-1);
  }

  unblock(): void {
    this.#run.busier(1);
  }

  /** Ask until there is an outcome, and let the run be suspended meanwhile. */
  async wait(
    step: StepRef,
    ask: (engine: Engine, lease: Lease) => Promise<Recorded | null>,
    isSleep = false,
  ): Promise<Recorded> {
    const run = this.#run;
    return this.until(step, isSleep, async () =>
      (await run.call((engine) => engine.lookupStep(run.lease, step))) ??
      (await run.call((engine) => ask(engine, run.lease))),
    );
  }

  /** The same for any question, whose answer is null as long as the step at `at`
   * has to wait. `onlyTime`: it waits for nothing else, as a sleep. */
  async until<T>(at: Position, onlyTime: boolean, ask: () => Promise<T | null>): Promise<T> {
    let pause = FIRST_PAUSE_MS;
    for (;;) {
      const found = await ask();
      if (found !== null) return found;
      await this.#run.waitFor(this, at, onlyTime, pause);
      pause = Math.min(pause * 2, LONGEST_PAUSE_MS);
    }
  }
}

/** The results of all functions, each run as a branch of its own (API.md
 * section 7). If some fail, the error of the first in the list is thrown,
 * once all are over. */
export function parallel<const F extends readonly (() => unknown)[]>(
  functions: F,
): Promise<{ -readonly [K in keyof F]: Awaited<ReturnType<F[K]>> }> {
  type Results = { -readonly [K in keyof F]: Awaited<ReturnType<F[K]>> };
  const list = [...functions];
  if (!list.every((f) => typeof f === "function")) {
    throw new TypeError("parallel() takes a list of functions: parallel([() => a(), () => b()])");
  }
  const parent = workflowBranch("parallel");
  return parent.operation("parallel", async (op) => {
    const { run } = parent;
    const branches = list.map(() => parent.child());
    for (const branch of branches) run.addBranch(branch);
    op.block();
    const results = await Promise.allSettled(
      list.map(async (f, i) => {
        const branch = branches[i]!;
        try {
          return await scope.run({ branch }, async () => f());
        } finally {
          run.removeBranch(branch);
        }
      }),
    );
    op.unblock();
    for (const result of results) if (result.status === "rejected") throw result.reason;
    return results.map((r) => (r as PromiseFulfilledResult<unknown>).value) as Results;
  });
}

/** The id of the current run, in workflow code and in steps. */
export function currentWorkflowId(): string {
  const current = scope.getStore();
  if (!current) {
    throw new NotInWorkflowError("currentWorkflowId can only be called in a running workflow");
  }
  return current.branch.run.lease.workflowId;
}

export function notFound(workflowId: string): NotFoundError {
  return new NotFoundError(`unknown workflow id ${JSON.stringify(workflowId)}`);
}
