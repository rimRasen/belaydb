// Log entries (API.md section 6). Payloads never go in, nor do the messages of
// errors that user code threw; the class names of errors may.

export type LogLevel = "debug" | "info" | "warn" | "error";

export interface LogEntry {
  level: LogLevel;
  /** A fixed name for what happened, such as `run_completed`. */
  event: string;
  /** The same in words. */
  message: string;
  workflowId?: string;
  workflow?: string;
  attempt?: number;
  workerId?: string;
  [field: string]: unknown;
}

export type Logger = (entry: LogEntry) => void;

/** Warnings and errors go to stderr. */
export const defaultLogger: Logger = ({ level, message }) => {
  if (level === "warn" || level === "error") console.error(`belaydb ${level}: ${message}`);
};

/** A logger that can't disturb the worker. */
export function safely(log: Logger): Logger {
  return (entry) => {
    try {
      log(entry);
    } catch (error) {
      console.error("belaydb: the log function threw", error);
    }
  };
}
