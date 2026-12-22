// Spans and metrics for the user's own OpenTelemetry (API.md section 14).
//
// The user hands in the `@opentelemetry/api` module that their application uses.
// Where the data goes, if anywhere, is up to the OpenTelemetry SDK that they set
// up; belaydb sends nothing (D194). As in the logs, payloads never go in, nor
// do the messages of errors that user code threw.
import type { Logger } from "./log.ts";
import type { Lease } from "./native.ts";
import { native } from "./native.ts";
import type { Position } from "./run.ts";

type Attributes = Record<string, string | number>;

interface Span {
  setAttributes(attributes: Attributes): unknown;
  setStatus(status: { code: number }): unknown;
  end(): void;
}

interface Histogram {
  record(value: number, attributes?: Attributes): void;
}

/** The parts of `@opentelemetry/api` that belaydb uses. Pass the module itself:
 * `import * as otel from "@opentelemetry/api"`. */
export interface OpenTelemetryApi {
  readonly ROOT_CONTEXT: unknown;
  readonly SpanStatusCode: { readonly ERROR: number };
  readonly context: {
    active(): unknown;
    with(context: any, fn: () => any): any;
  };
  readonly trace: {
    getTracer(name: string, version?: string): {
      startSpan(name: string, options?: { attributes?: Attributes }, context?: any): Span;
    };
    setSpan(context: any, span: any): unknown;
  };
  readonly metrics: {
    getMeter(name: string, version?: string): {
      createHistogram(name: string, options?: { unit?: string; description?: string }): Histogram;
    };
  };
}

/** One execution of a run or a step. This one records nothing. */
export class Recording {
  /** Call the function with the span as the current one. */
  within<T>(fn: () => T): T {
    return fn();
  }

  /** How it ended. The last call counts. */
  ended(_outcome: string, _errorType?: string): void {}

  end(): void {}
}

/** The default: nothing is recorded. */
export class Telemetry {
  static readonly #nothing = new Recording();

  run(_lease: Lease): Recording {
    return Telemetry.#nothing;
  }

  step(_lease: Lease, _at: Position, _name: string): Recording {
    return Telemetry.#nothing;
  }
}

export class OpenTelemetry extends Telemetry {
  readonly #api: OpenTelemetryApi;
  readonly #log: Logger;
  readonly #tracer: ReturnType<OpenTelemetryApi["trace"]["getTracer"]>;
  readonly #runs: Histogram;
  readonly #steps: Histogram;
  #failed = false;

  constructor(api: OpenTelemetryApi, log: Logger) {
    super();
    if (typeof api?.trace?.getTracer !== "function" || typeof api.metrics?.getMeter !== "function") {
      throw new TypeError(
        'telemetry must be the OpenTelemetry API: import * as otel from "@opentelemetry/api"',
      );
    }
    this.#api = api;
    this.#log = log;
    const version = native.version();
    this.#tracer = api.trace.getTracer("belaydb", version);
    const meter = api.metrics.getMeter("belaydb", version);
    const histogram = (name: string, description: string): Histogram =>
      meter.createHistogram(name, { unit: "s", description });
    this.#runs = histogram("belaydb.run.duration", "Executions of workflow runs");
    this.#steps = histogram("belaydb.step.duration", "Executions of steps");
  }

  override run(lease: Lease): Recording {
    const { name, workflowId, attempt, owner } = lease;
    // A trace of its own, also if runWorker was called inside a span.
    return this.#start(`run ${name}`, this.#runs, { "belaydb.workflow": name }, {
      "belaydb.workflow_id": workflowId,
      "belaydb.attempt": attempt,
      "belaydb.worker_id": owner,
    }, true);
  }

  override step(lease: Lease, at: Position, name: string): Recording {
    const labels = { "belaydb.workflow": lease.name, "belaydb.step": name };
    return this.#start(`step ${name}`, this.#steps, labels, {
      "belaydb.workflow_id": lease.workflowId,
      "belaydb.step_position": at.branch ? `${at.branch}/${at.index}` : String(at.index),
    });
  }

  /** `labels` go on the span and the metric; `details`, which hold IDs, only on
   * the span: as a label, each run would make a new time series. */
  #start(
    name: string,
    duration: Histogram,
    labels: Attributes,
    details: Attributes,
    root = false,
  ): Recording {
    const api = this.#api;
    const started = performance.now();
    let span: Span | undefined;
    let current: unknown;
    this.#try(() => {
      const parent = root ? api.ROOT_CONTEXT : api.context.active();
      span = this.#tracer.startSpan(name, { attributes: { ...labels, ...details } }, parent);
      current = api.trace.setSpan(parent, span);
    });
    let outcome = "interrupted"; // unless somebody says otherwise
    let errorType: string | undefined;
    const attempt = (f: () => void): void => this.#try(f);
    return new (class extends Recording {
      override within<T>(fn: () => T): T {
        if (current === undefined) return fn();
        // Not in `attempt`: what `fn` throws is the caller's. But it must be
        // called once, whatever happens.
        let result: { value: T } | { error: unknown } | undefined;
        const once = (): void => {
          try {
            result = { value: fn() };
          } catch (error) {
            result = { error };
          }
        };
        attempt(() => api.context.with(current, once));
        if (!result) once();
        const done = result as unknown as { value: T } | { error: unknown };
        if ("error" in done) throw done.error;
        return done.value;
      }

      override ended(how: string, type?: string): void {
        outcome = how;
        errorType = type;
      }

      override end(): void {
        const seconds = (performance.now() - started) / 1000;
        const all: Attributes = { ...labels, "belaydb.outcome": outcome };
        if (errorType !== undefined) all["error.type"] = errorType;
        attempt(() => {
          span?.setAttributes(all);
          if (errorType !== undefined) span?.setStatus({ code: api.SpanStatusCode.ERROR });
          span?.end();
          duration.record(seconds, all);
        });
      }
    })();
  }

  /** Whatever goes wrong here is no reason to fail a run. */
  #try(f: () => void): void {
    try {
      f();
    } catch (error) {
      if (this.#failed) return;
      this.#failed = true;
      const errorType = error instanceof Error ? error.name : typeof error;
      const message = `recording telemetry failed (${errorType}); further failures are not logged`;
      this.#log({ level: "warn", event: "telemetry_failed", message, errorType });
    }
  }
}
