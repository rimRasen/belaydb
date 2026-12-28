// belaydb: durable execution on a single SQLite file. Contract: API.md.
import { native } from "./native.ts";

export { App, WorkflowHandle } from "./app.ts";
export type {
  AppOptions,
  PruneOptions,
  QueueOptions,
  ResultOptions,
  ScheduleInfo,
  ScheduleOptions,
  StartOptions,
  Step,
  StepRecord,
  Workflow,
  WorkflowStatus,
} from "./app.ts";
export {
  AlreadyFinishedError,
  BelayError,
  DatabaseReplacedError,
  DivergenceError,
  NotFailedError,
  NotFoundError,
  NotInStepError,
  NotInWorkflowError,
  PayloadTooLargeError,
  SqlError,
  StepError,
  StorageError,
  WaitTimeoutError,
  WorkflowCancelledError,
  WorkflowConflictError,
  WorkflowFailedError,
} from "./errors.ts";
export type { LogEntry, Logger, LogLevel } from "./log.ts";
export { currentWorkflowId, parallel } from "./run.ts";
export type { SqlCell, SqlParams, SqlResult, SqlValue } from "./sql.ts";
export { NotYet, abortSignal, idempotencyKey } from "./steps.ts";
export type { Retry, StepOptions, Transaction } from "./steps.ts";
export { ChildHandle, continueAsNew, patched, recv, send, sleep, startChild } from "./waits.ts";
export type { OpenTelemetryApi } from "./telemetry.ts";
export type { RecvOptions, SendOptions } from "./waits.ts";
export type { WorkerOptions } from "./worker.ts";

/** A clock that only moves when told to. For tests. */
export const ManualClock = native.ManualClock;
export type ManualClock = InstanceType<typeof native.ManualClock>;
export const version: string = native.version();
export const sqliteVersion: string = native.sqliteVersion();
