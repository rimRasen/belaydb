# belaydb Python API: Telemetry

Part of the contract in [`API.md`](../API.md); section numbers are global.

## 17. Telemetry

`App(..., telemetry: bool = False)`. With `True`, workers record spans and
metrics through the OpenTelemetry **API** (`pip install 'belaydb[otel]'`; if it
is missing, the App raises `ImportError` and creates no file). Where they go is up
to the OpenTelemetry SDK of the application; belaydb sends nothing. The global
providers are looked up when the App is created.

**Spans**, by the tracer `belaydb`:

| Name | When | Attributes |
|---|---|---|
| `run <workflow>` | each execution of a run; always the root of a trace | `belaydb.workflow`, `belaydb.workflow_id`, `belaydb.attempt`, `belaydb.worker_id`, `belaydb.outcome`, `error.type` |
| `step <step>` | each execution of a step in a workflow, below the run's span and current while the function runs; for a transaction step until after the commit | `belaydb.workflow`, `belaydb.workflow_id`, `belaydb.step`, `belaydb.step_position`, `belaydb.outcome`, `error.type` |

- `belaydb.outcome` of a run: `completed`, `failed`, `suspended`,
  `continued` (section 20), `abandoned`. The
  first two only once the end is stored. Of a step: `ok`, `not_yet`
  (section 21; no error), `error`, `interrupted`.
  `ok` says that the function returned, not that its result is stored already.
- `error.type` is the class name of the error, and only there if there is one; the
  span's status is then an error, without a description.
- A step whose stored result is used has no span, nor has a step called outside a
  workflow.

**Metrics**, by the meter `belaydb`: the histograms `belaydb.run.duration` and
`belaydb.step.duration` in seconds of real time, with `belaydb.workflow`,
`belaydb.step`, `belaydb.outcome` and `error.type`.

Inputs, results, messages of errors and tracebacks are never recorded. An error
while recording changes nothing for the run; the first one of an App is logged
(`telemetry_failed`).
