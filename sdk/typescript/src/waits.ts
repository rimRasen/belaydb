// Sleeps, messages and child workflows in workflow code (API.md sections 5, 8, 9).
// Each is a step. Those that may have to wait let the run be suspended.
import { createHash } from "node:crypto";

import type { StartOptions, Workflow } from "./app.ts";
import {
  AlreadyFinishedError,
  BelayError,
  type Failure,
  WaitTimeoutError,
  WorkflowCancelledError,
  WorkflowConflictError,
  WorkflowFailedError,
} from "./errors.ts";
import { fingerprint } from "./fingerprint.ts";
import { toJson } from "./json.ts";
import { type ChildRequest, type Recorded, type StepRef, native } from "./native.ts";
import { never, notFound, workflowBranch } from "./run.ts";
import { checkMs, checkName, checkString, stepRef } from "./steps.ts";

const encoded = native.encodings();
const SLEEP_STEP = "belaydb.sleep";

/** The recorded name of the step. It holds the topic or target, so that a
 * changed one is noticed on a replay (G10). */
function stepName(kind: string, what: string): string {
  const name = `${kind}:${what}`;
  if (Buffer.byteLength(name) <= 255) return name;
  return `${kind}:#${createHash("sha256").update(what).digest("hex")}`;
}

/** A recorded payload for people, as `history()` shows it. */
export function decode({ text, encoding }: Recorded): unknown {
  const quoted = JSON.stringify(text);
  switch (encoding) {
    case "json":
      return JSON.parse(text);
    case encoded.sleep:
      return { sleepUntilMs: Number(text) };
    case encoded.recoveryLimit:
      return {
        type: "RecoveryLimitError",
        message:
          `given up after ${text} recoveries in a row without finishing a step: ` +
          "its worker process keeps dying or stalling while it runs",
      };
    case encoded.send:
      return text;
    case encoded.child:
      return { workflowId: text };
    case encoded.undeliverable:
      return text === "not_found"
        ? { type: "NotFoundError", message: "unknown workflow id" }
        : { type: "AlreadyFinishedError", message: `the workflow is already ${text}` };
    case encoded.timeout:
      return { type: "WaitTimeoutError", message: "nothing arrived in time" };
    case encoded.childConflict:
      return {
        type: "WorkflowConflictError",
        message: `${quoted} is another workflow or has other input`,
      };
    case encoded.cancelled:
      return { type: "WorkflowCancelledError", message: `workflow ${quoted} was cancelled` };
    case encoded.notFound:
      return { type: "NotFoundError", message: `unknown workflow id ${quoted}` };
    default:
      throw new BelayError(`cannot decode a payload with encoding ${JSON.stringify(encoding)}`);
  }
}

/** What a recorded outcome means to workflow code: a value or an error. */
export function valueOf(outcome: Recorded, about: string): unknown {
  const { text, encoding, ok } = outcome;
  switch (encoding) {
    case encoded.send:
      return text === "sent";
    case encoded.timeout:
      throw new WaitTimeoutError(`nothing arrived in time: ${about}`);
    case encoded.undeliverable:
      if (text === "not_found") throw notFound(about);
      throw new AlreadyFinishedError(`workflow ${JSON.stringify(about)} is already ${text}`);
    case encoded.notFound:
      throw notFound(about);
    case encoded.cancelled:
      throw new WorkflowCancelledError(about);
    case encoded.childConflict: {
      const message = `workflow id ${JSON.stringify(text)} already belongs to another workflow, or has another input`;
      throw new WorkflowConflictError(text, message);
    }
    default: {
      const value = decode(outcome);
      if (ok) return value;
      const { type, message } = failureIn(value);
      throw new WorkflowFailedError(type, message, about);
    }
  }
}

/** A recorded failure, tolerantly: another SDK may have written it. */
export function failureIn(value: unknown): Failure {
  if (value !== null && typeof value === "object") {
    const { type = "Error", message = "" } = value as Partial<Failure>;
    return { type: String(type), message: String(message) };
  }
  return { type: "Error", message: String(value) };
}

export function payloadOf(args: readonly unknown[]): string {
  if (!Array.isArray(args)) throw new TypeError("the workflow's arguments must be an array");
  // The same shape as Python's, whose workflows also take keyword arguments.
  const items = toJson(args, "args");
  return `{"args": ${items}, "kwargs": {}}`;
}

// ---------------------------------------------------------------------------

/** Durable sleep: a restart doesn't make it longer. */
export function sleep(durationMs: number): Promise<void> {
  const branch = workflowBranch("sleep");
  const ms = checkMs("durationMs", durationMs);
  return branch.operation("sleep", async (op) => {
    const step = stepRef(branch.next(), SLEEP_STEP);
    await op.wait(step, (engine, lease) => engine.beginSleep(lease, step, ms), true);
  });
}

/** May this run take the changed code called `name`? False if it was already
 * past this point with the old code (API.md 15). Must be awaited. */
export function patched(name: string): Promise<boolean> {
  const branch = workflowBranch("patched");
  const { run } = branch;
  checkName("patch", name);
  return branch.operation("patched", () => {
    const here = stepRef({ branch: branch.path, index: branch.steps }, name);
    const { children } = branch;
    return run.call((engine) => engine.patched(run.lease, here, children));
  });
}

export interface SendOptions {
  /** Default "default". */
  topic?: string;
  /** Send at most one message with this key to the run. */
  idempotencyKey?: string;
}

/** Send a message to another run, exactly once. False if its key was known. */
export function send(
  workflowId: string,
  value: unknown,
  options: SendOptions = {},
): Promise<boolean> {
  const branch = workflowBranch("send");
  const { run } = branch;
  const { topic = "default", idempotencyKey } = options;
  checkString("workflowId", workflowId);
  checkString("topic", topic);
  if (idempotencyKey !== undefined) checkString("idempotencyKey", idempotencyKey);
  const body = toJson(value, "the message");
  const print = fingerprint([workflowId, value, idempotencyKey]);
  return branch.operation("send", async () => {
    const step = stepRef(branch.next(), stepName("send", topic), print);
    const outcome =
      (await run.call((engine) => engine.lookupStep(run.lease, step))) ??
      (await run.call((engine) =>
        engine.sendStep(run.lease, step, workflowId, topic, body, idempotencyKey),
      ));
    return valueOf(outcome, workflowId) as boolean;
  });
}

export interface RecvOptions {
  /** Throw a WaitTimeoutError after this time. Without it, wait for ever. */
  timeoutMs?: number;
}

/** Take the next message of `topic`; wait if there is none. */
export function recv<T = unknown>(topic = "default", options: RecvOptions = {}): Promise<T> {
  const branch = workflowBranch("recv");
  checkString("topic", topic);
  const timeout = optionalMs(options.timeoutMs);
  return branch.operation("recv", async (op) => {
    const step = stepRef(branch.next(), stepName("recv", topic));
    const outcome = await op.wait(step, (engine, lease) =>
      engine.recv(lease, step, topic, timeout),
    );
    return valueOf(outcome, `message of topic ${JSON.stringify(topic)}`) as T;
  });
}

function optionalMs(timeoutMs: number | undefined): number | undefined {
  return timeoutMs === undefined ? undefined : checkMs("timeoutMs", timeoutMs);
}

/** Another run, as seen from workflow code. */
export class ChildHandle<R = unknown> {
  readonly workflowId: string;

  constructor(workflowId: string) {
    this.workflowId = checkString("workflowId", workflowId);
  }

  /** Wait for the run to end and return its result. */
  result(options: RecvOptions = {}): Promise<R> {
    const branch = workflowBranch("result");
    const target = this.workflowId;
    const timeout = optionalMs(options.timeoutMs);
    return branch.operation("result", async (op) => {
      const step = stepRef(branch.next(), stepName("result", target));
      const outcome = await op.wait(step, (engine, lease) =>
        engine.waitRun(lease, step, target, timeout),
      );
      return valueOf(outcome, target) as R;
    });
  }
}

/** Start another workflow, exactly once. */
export function startChild<A extends unknown[], R>(
  workflow: Workflow<A, R>,
  args: NoInfer<A>,
  options: StartOptions = {},
): Promise<ChildHandle<R>> {
  const branch = workflowBranch("startChild");
  const { run } = branch;
  const { workflowId, queue } = options;
  const child: ChildRequest = { workflow: workflow.workflowName, input: payloadOf(args) };
  checkString("the workflow's name", child.workflow);
  if (workflowId !== undefined) child.workflowId = checkString("workflowId", workflowId);
  if (queue !== undefined) child.queue = checkString("queue", queue);
  const print = fingerprint([workflowId, args]);
  return branch.operation("startChild", async () => {
    const step: StepRef = stepRef(branch.next(), stepName("child", child.workflow), print);
    const outcome =
      (await run.call((engine) => engine.lookupStep(run.lease, step))) ??
      (await run.call((engine) => engine.startChild(run.lease, step, child)));
    if (outcome.encoding !== encoded.child) valueOf(outcome, "");
    return new ChildHandle<R>(outcome.text);
  });
}

/** Call this workflow again from its beginning, as the same run but with these
 * arguments and an empty history (API.md section 17). Never settles. */
export async function continueAsNew(...args: unknown[]): Promise<never> {
  const branch = workflowBranch("continueAsNew");
  const { run } = branch;
  // An operation that goes on would be lost with the round.
  if (branch !== run.main || branch.open > 0) {
    throw new BelayError(
      "continueAsNew() was called while a parallel branch or a step is unfinished; " +
        "await them first, and call it in the workflow itself",
    );
  }
  run.stopWith({ kind: "continued", input: payloadOf(args) });
  return never();
}
