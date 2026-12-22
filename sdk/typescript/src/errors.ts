// The error classes (API.md section 8), and how the binding's errors become them.

/** Base class of all belaydb errors. */
export class BelayError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    // Not from the constructor: bundlers rename classes.
    this.name = "BelayError";
  }
}

function named(error: BelayError, name: string): void {
  error.name = name;
}

/** The database failed. If `retryable`, trying again may succeed. */
export class StorageError extends BelayError {
  readonly retryable: boolean;
  constructor(message: string, retryable = false) {
    super(message);
    named(this, "StorageError");
    this.retryable = retryable;
  }
}

/** The write-ahead log was deleted under the open database. Restart the process. */
export class DatabaseReplacedError extends StorageError {
  constructor(message: string) {
    super(message, false);
    named(this, "DatabaseReplacedError");
  }
}

/** Your SQL failed or was refused, or its transaction is over. */
export class SqlError extends BelayError {
  /** SQLite's extended result code, if SQLite reported the error. */
  readonly sqliteCode: number | undefined;
  constructor(message: string, sqliteCode?: number) {
    super(message);
    named(this, "SqlError");
    this.sqliteCode = sqliteCode;
  }
}

export class NotFoundError extends BelayError {
  constructor(message: string) {
    super(message);
    named(this, "NotFoundError");
  }
}

export class AlreadyFinishedError extends BelayError {
  constructor(message: string) {
    super(message);
    named(this, "AlreadyFinishedError");
  }
}

/** `handle.retry()` of a run that has not failed. */
export class NotFailedError extends BelayError {
  constructor(message: string) {
    super(message);
    named(this, "NotFailedError");
  }
}

export class PayloadTooLargeError extends BelayError {
  constructor(message: string) {
    super(message);
    named(this, "PayloadTooLargeError");
  }
}

/** The code no longer matches what the run has recorded (G10). */
export class DivergenceError extends BelayError {
  constructor(message: string) {
    super(message);
    named(this, "DivergenceError");
  }
}

/** Internal: another worker owns the run, or it was cancelled. */
export class LeaseLostError extends BelayError {
  constructor(message: string) {
    super(message);
    named(this, "LeaseLostError");
  }
}

/** A step failed for good, with no tries left. */
export class StepError extends BelayError {
  readonly stepName: string;
  readonly errorType: string;
  readonly errorMessage: string;
  readonly attempts: number;
  constructor(
    stepName: string,
    errorType: string,
    errorMessage: string,
    attempts: number,
    options?: ErrorOptions,
  ) {
    const detail = errorMessage ? `${errorType}: ${errorMessage}` : errorType;
    super(`step ${JSON.stringify(stepName)} failed after ${attempts} attempt(s): ${detail}`, options);
    named(this, "StepError");
    this.stepName = stepName;
    this.errorType = errorType;
    this.errorMessage = errorMessage;
    this.attempts = attempts;
  }
}

/** The run whose result was asked for has failed. */
export class WorkflowFailedError extends BelayError {
  readonly errorType: string;
  readonly errorMessage: string;
  readonly workflowId: string;
  constructor(errorType: string, errorMessage: string, workflowId: string) {
    super(errorMessage ? `${errorType}: ${errorMessage}` : errorType);
    named(this, "WorkflowFailedError");
    this.errorType = errorType;
    this.errorMessage = errorMessage;
    this.workflowId = workflowId;
  }
}

export class WorkflowCancelledError extends BelayError {
  readonly workflowId: string;
  constructor(workflowId: string) {
    super(`workflow ${JSON.stringify(workflowId)} was cancelled`);
    named(this, "WorkflowCancelledError");
    this.workflowId = workflowId;
  }
}

/** The id already belongs to a run of another workflow, or a child with other input. */
export class WorkflowConflictError extends BelayError {
  readonly workflowId: string;
  constructor(workflowId: string, message: string) {
    super(message);
    named(this, "WorkflowConflictError");
    this.workflowId = workflowId;
  }
}

/** Nothing arrived within `timeoutMs`. */
export class WaitTimeoutError extends BelayError {
  constructor(message: string) {
    super(message);
    named(this, "WaitTimeoutError");
  }
}

/** Called outside a running workflow, or inside a step. */
export class NotInWorkflowError extends BelayError {
  constructor(message: string) {
    super(message);
    named(this, "NotInWorkflowError");
  }
}

/** Called outside a running step. */
export class NotInStepError extends BelayError {
  constructor(message: string) {
    super(message);
    named(this, "NotInStepError");
  }
}

interface Detail {
  code: string;
  message: string;
  retryable: boolean;
  sqlite: number | null;
}

/** The binding puts the details of its errors into the message, as JSON. */
export function translate(error: unknown): unknown {
  if (!(error instanceof Error) || !error.message.startsWith('{"')) return error;
  let detail: Detail;
  try {
    detail = JSON.parse(error.message) as Detail;
  } catch {
    return error;
  }
  const { code, message } = detail;
  switch (code) {
    case "storage":
      return new StorageError(message, detail.retryable);
    case "database_replaced":
      return new DatabaseReplacedError(message);
    case "sql":
      return new SqlError(message, detail.sqlite ?? undefined);
    case "lease_lost":
      return new LeaseLostError(message);
    case "divergence":
      return new DivergenceError(message);
    case "not_found":
      return new NotFoundError(message);
    case "already_finished":
      return new AlreadyFinishedError(message);
    case "not_failed":
      return new NotFailedError(message);
    case "payload_too_large":
      return new PayloadTooLargeError(message);
    case "invalid":
      return new RangeError(message);
    default:
      return new BelayError(message);
  }
}

const MAX_MESSAGE = 10_000;

export interface Failure {
  type: string;
  message: string;
}

/** What is stored of an error. User code may throw anything. */
export function failureOf(error: unknown): Failure {
  try {
    if (error instanceof Error) {
      const own = error.name && error.name !== "Error" ? error.name : error.constructor.name;
      return { type: String(own || "Error"), message: cut(String(error.message)) };
    }
    return { type: "Error", message: cut(String(error)) };
  } catch {
    return { type: "Error", message: "(an error that can't be read)" };
  }
}

function cut(message: string): string {
  // Some errors quote a whole document. Over the payload limit the failure
  // could not be recorded at all.
  return message.length > MAX_MESSAGE ? `${message.slice(0, MAX_MESSAGE)}... [cut]` : message;
}
