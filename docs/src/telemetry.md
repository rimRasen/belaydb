# Traces and metrics (OpenTelemetry)

[OpenTelemetry](https://opentelemetry.io) is a common format for two things:

- **Traces** show where time went. A trace is made of *spans*: named pieces of
  work with a start and an end, one inside the other.
- **Metrics** are numbers over time, such as "failed steps per minute".

belaydb can record both, so that your workflows appear next to your web requests
and database calls in the tool you already use. It is off until you turn it on.
New in 0.2.0.

**belaydb itself sends nothing.** It hands its spans and metrics to the
OpenTelemetry that *your application* has set up, and that decides where they
go. Without such a setup they go nowhere.

## Turn it on

Python: `pip install 'belaydb[otel]' opentelemetry-sdk`

```python
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import ConsoleSpanExporter, SimpleSpanProcessor

import belaydb

# Your own setup. This one prints; a real one sends to your tracing service.
provider = TracerProvider()
provider.add_span_processor(SimpleSpanProcessor(ConsoleSpanExporter()))
trace.set_tracer_provider(provider)

app = belaydb.App("app.db", telemetry=True)


@app.step()
def add(a, b):
    return a + b


@app.workflow()
def total():
    return add(1, 2)


app.start(total)
app.run_worker(until_idle=True)
```

TypeScript: pass the API module that your application uses.

```js
import * as otel from "@opentelemetry/api";
import { ConsoleSpanExporter, NodeTracerProvider, SimpleSpanProcessor } from "@opentelemetry/sdk-trace-node";
import { App } from "belaydb";

const spanProcessors = [new SimpleSpanProcessor(new ConsoleSpanExporter())];
new NodeTracerProvider({ spanProcessors }).register();

const app = new App("app.db", { telemetry: otel });
const add = app.step("add", (a, b) => a + b);
const total = app.workflow("total", async () => add(1, 2));

await app.start(total, []);
await app.runWorker({ untilIdle: true });
await app.close();
```

Set up OpenTelemetry before you create the App.

## What you see

| Span | One for each | How it can end (`belaydb.outcome`) |
|---|---|---|
| `run <workflow>` | execution of a run by a worker | `completed`, `failed`, `suspended` (it waits, and will go on later), `continued` (it goes on in a [fresh round](long-running.md)), `abandoned` (another worker has it, it was cancelled, or the worker stops) |
| `step <name>` | execution of a step | `ok`, `not_yet` (it asked to be [executed again later](python.md#waiting-for-something-outside); no error), `error`, `interrupted` (the run was stopped meanwhile) |

- Spans that your own code or a library makes inside a step appear below the
  step's span.
- A step whose stored result is used again has no span: nothing was executed.
- Two metrics, `belaydb.run.duration` and `belaydb.step.duration`, are histograms
  in seconds, by workflow, step, outcome and kind of error. The number of
  failures is their count with the outcome `error` or `failed`.

## Good to know

- **One run can be several traces.** Each time a worker takes the run, after a
  sleep, a retry or a crash, a new trace starts. Search for the attribute
  `belaydb.workflow_id` to find all of them.
- **A killed process sends nothing about what it was doing.** A span is handed
  over when it ends. The history in the database is complete, the traces aren't:
  use `belaydb show` to find out what happened to a run.
- **Names and workflow IDs leave your application** if you send the spans
  somewhere, so don't put personal data in them. Inputs, results and the
  messages of errors are never recorded, only the error's class name.
- If recording fails, the run goes on. The first such failure is logged
  (`telemetry_failed`).
