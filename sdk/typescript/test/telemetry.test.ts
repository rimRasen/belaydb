// Spans and metrics (API.md 14), with the real OpenTelemetry SDK.
import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import { beforeEach, test } from "node:test";

import * as otel from "@opentelemetry/api";
import {
  AggregationTemporality,
  InMemoryMetricExporter,
  MeterProvider,
  PeriodicExportingMetricReader,
} from "@opentelemetry/sdk-metrics";
import {
  InMemorySpanExporter,
  NodeTracerProvider,
  type ReadableSpan,
  SimpleSpanProcessor,
} from "@opentelemetry/sdk-trace-node";
import * as belaydb from "belaydb";
import { fixture, pause, tempFile } from "./helpers.ts";

const SECRET = "hunter2";

const exporter = new InMemorySpanExporter();
new NodeTracerProvider({ spanProcessors: [new SimpleSpanProcessor(exporter)] }).register();
const metrics = new InMemoryMetricExporter(AggregationTemporality.CUMULATIVE);
const reader = new PeriodicExportingMetricReader({
  exporter: metrics,
  exportIntervalMillis: 1_000_000,
});
const meters = new MeterProvider({ readers: [reader] });
otel.metrics.setGlobalMeterProvider(meters);
const users = otel.trace.getTracer("the user's own");

beforeEach(() => exporter.reset());

const spans = (): ReadableSpan[] => exporter.getFinishedSpans();
const parentOf = (span: ReadableSpan): string | undefined => span.parentSpanContext?.spanId;

function only(name: string): ReadableSpan {
  const found = spans().filter((s) => s.name === name);
  assert.equal(found.length, 1, `${name} in ${spans().map((s) => s.name)}`);
  return found[0]!;
}

/** Everything that is recorded, as text. */
const text = (): string =>
  JSON.stringify(spans().map((s) => [s.name, s.attributes, s.status, s.events]));

async function points(name: string, workflow: string): Promise<[otel.Attributes, number][]> {
  metrics.reset();
  await meters.forceFlush();
  return metrics
    .getMetrics()
    .flatMap((r) => r.scopeMetrics)
    .filter((s) => s.scope.name === "belaydb")
    .flatMap((s) => s.metrics)
    .filter((m) => m.descriptor.name === name)
    .flatMap((m) => m.dataPoints as { attributes: otel.Attributes; value: { count: number } }[])
    .filter((p) => p.attributes["belaydb.workflow"] === workflow)
    .map((p) => [p.attributes, p.value.count]);
}

test("spans of runs and steps", async (t) => {
  const { app, drain } = fixture(t, { telemetry: otel });
  const plain = app.step("plain", async () => {
    await pause(1);
    return users.startActiveSpan("user's own", (span) => {
      span.end();
      return 1;
    });
  });
  const tx = app.transactionStep("tx", () => 2);
  const later = app.step("later", async () => pause(1));
  const one = app.workflow("one", async () => (await plain()) + (await tx()));
  const both = app.workflow("both", async () => {
    await belaydb.parallel([() => later(), () => later()]);
  });
  await app.start(one, [], { workflowId: "1" });
  await app.start(both, [], { workflowId: "2" });
  await users.startActiveSpan("around the worker", async (span) => {
    await drain();
    span.end();
  });

  const run = only("run one");
  assert.equal(parentOf(run), undefined, "a trace of its own");
  assert.equal(run.attributes["belaydb.workflow_id"], "1");
  assert.equal(run.attributes["belaydb.attempt"], 1);
  assert.equal(run.attributes["belaydb.outcome"], "completed");
  assert.equal(parentOf(only("step plain")), run.spanContext().spanId);
  assert.equal(only("step plain").attributes["belaydb.step_position"], "0");
  assert.equal(only("step plain").attributes["belaydb.outcome"], "ok");
  assert.equal(parentOf(only("step tx")), run.spanContext().spanId);
  assert.equal(only("step tx").attributes["belaydb.outcome"], "ok");
  assert.equal(parentOf(only("user's own")), only("step plain").spanContext().spanId);
  const twice = spans().filter((s) => s.name === "step later");
  const parent = only("run both").spanContext().spanId;
  assert.deepEqual(twice.map(parentOf), [parent, parent]);
});

test("replays, suspensions and errors", async (t) => {
  const { app, clock, drain } = fixture(t, { telemetry: otel });
  const once = app.step("once", () => SECRET);
  const retry = { maxAttempts: 2, initialBackoffMs: 1000 };
  const fail = (x: string): void => {
    throw new RangeError(x);
  };
  const bad = app.step("bad", fail, { retry });
  const flaky = app.workflow("flaky", async () => {
    await once();
    await belaydb.sleep(5000);
    await bad(SECRET);
  });
  await app.start(flaky, [], { workflowId: "unique-run-id" });
  for (let i = 0; i < 3; i++) {
    await drain();
    clock.advanceMs(10_000);
  }
  assert.deepEqual(
    spans().map((s) => [s.name, s.attributes["belaydb.outcome"]]),
    [
      ["step once", "ok"],
      ["run flaky", "suspended"], // the sleep
      ["step bad", "error"],
      ["run flaky", "suspended"], // the delay before the retry
      ["step bad", "error"],
      ["run flaky", "failed"],
    ],
  );
  assert.equal(spans()[2]!.attributes["error.type"], "RangeError");
  assert.equal(spans()[2]!.status.code, otel.SpanStatusCode.ERROR);
  assert.equal(spans()[5]!.status.code, otel.SpanStatusCode.ERROR);
  assert.ok(!text().includes(SECRET));

  const steps = await points("belaydb.step.duration", "flaky");
  const labels = {
    "belaydb.workflow": "flaky",
    "belaydb.step": "bad",
    "belaydb.outcome": "error",
    "error.type": "RangeError",
  };
  assert.deepEqual(steps.filter(([a]) => a["belaydb.step"] === "bad"), [[labels, 2]]);
  const runs = await points("belaydb.run.duration", "flaky");
  assert.deepEqual(Object.fromEntries(runs.map(([a, n]) => [a["belaydb.outcome"], n])), {
    suspended: 2,
    failed: 1,
  });
  assert.ok(!JSON.stringify([steps, runs]).includes("unique-run-id"));
});

test("transaction steps and timeouts report their errors", async (t) => {
  const { app, drain } = fixture(t, { telemetry: otel });
  const retry = { maxAttempts: 1 };
  const fail = (): void => {
    throw new RangeError(SECRET);
  };
  const tx = app.transactionStep("tx", fail, { retry });
  const slow = app.step("slow", async () => pause(50), { retry, timeoutMs: 5 });
  await app.start(app.workflow("a", async () => void (await tx())), []);
  await app.start(app.workflow("b", async () => slow()), []);
  await drain();
  assert.equal(only("step tx").attributes["error.type"], "RangeError");
  assert.equal(only("step slow").attributes["error.type"], "TimeoutError");
  assert.ok(!text().includes(SECRET));
});

test("the span of a transaction step includes the commit", async (t) => {
  const { app, drain } = fixture(t, { telemetry: otel });
  await app.transaction((tx) => {
    tx.execute("CREATE TABLE parent (id INTEGER PRIMARY KEY)");
    tx.execute(
      "CREATE TABLE child (id INTEGER REFERENCES parent (id) DEFERRABLE INITIALLY DEFERRED)",
    );
  });
  const orphan = app.transactionStep(
    "orphan",
    (tx) => void tx.execute("INSERT INTO child VALUES (1)"),
    { retry: { maxAttempts: 1 } },
  );
  await app.start(app.workflow("c", async () => orphan()), []);
  await drain();
  assert.equal(only("step orphan").attributes["belaydb.outcome"], "error");
  assert.equal(only("step orphan").attributes["error.type"], "SqlError");
});

test("nothing is recorded unless asked for", async (t) => {
  const { app, drain } = fixture(t);
  await app.start(app.workflow("quiet", async () => 1), []);
  await drain();
  assert.deepEqual(spans(), []);
});

test("broken telemetry fails no run", async (t) => {
  const broken = (): never => {
    throw new RangeError(SECRET);
  };
  let calls = 0;
  // Each part broken by itself: the later ones are reached only if the earlier work.
  const variants: Partial<belaydb.OpenTelemetryApi>[] = [
    { trace: { getTracer: () => ({ startSpan: broken }), setSpan: broken } },
    { context: { active: () => otel.ROOT_CONTEXT, with: broken } },
    { metrics: { getMeter: () => ({ createHistogram: () => ({ record: broken }) }) } },
  ];
  for (const variant of variants) {
    const { app, drain, log } = fixture(t, { telemetry: { ...otel, ...variant } });
    calls = 0;
    const one = app.step("one", () => ++calls);
    const handle = await app.start(app.workflow("flow", async () => one()), []);
    await drain();
    assert.equal(await handle.result({ timeoutMs: 0 }), 1);
    assert.equal(calls, 1);
    const events = log.filter((e) => e.level === "warn").map((e) => e.event);
    assert.deepEqual(events, ["telemetry_failed"]);
    assert.ok(!JSON.stringify(log).includes(SECRET));
  }
});

test("telemetry must be the API", (t) => {
  const path = tempFile(t);
  assert.throws(() => new belaydb.App(path, { telemetry: true as never }), /OpenTelemetry API/);
  assert.ok(!existsSync(path));
});

test("a step that says not yet is no error", async (t) => {
  const { app, clock, drain } = fixture(t, { telemetry: otel });
  let looks = 0;
  const say = (): void => {
    if (++looks % 2 === 1) throw new belaydb.NotYet(1000);
  };
  const look = app.step("look", say);
  const lookTx = app.transactionStep("look tx", say);
  await app.start(app.workflow("looks", async () => {
    await look();
    await lookTx();
  }), []);
  for (let i = 0; i < 3; i++) {
    await drain();
    clock.advanceMs(1000);
  }
  const steps = spans().filter((s) => s.name.startsWith("step look"));
  assert.deepEqual(
    steps.map((s) => [s.name, s.attributes["belaydb.outcome"]]),
    [["step look", "not_yet"], ["step look", "ok"], ["step look tx", "not_yet"], ["step look tx", "ok"]],
  );
  for (const step of steps) {
    assert.equal(step.attributes["error.type"], undefined);
    assert.notEqual(step.status.code, otel.SpanStatusCode.ERROR);
  }
});
