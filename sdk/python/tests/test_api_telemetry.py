"""Spans and metrics (API.md section 17), with the real OpenTelemetry SDK."""

from __future__ import annotations

import asyncio
import logging
import sys
import warnings

import pytest

import belaydb

SECRET = "hunter2"


@pytest.fixture(scope="session")
def otel():
    """OpenTelemetry's providers can be set only once per process."""
    pytest.importorskip("opentelemetry.sdk")
    from opentelemetry import metrics, trace
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import InMemoryMetricReader
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

    exporter, reader = InMemorySpanExporter(), InMemoryMetricReader()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    trace.set_tracer_provider(provider)
    metrics.set_meter_provider(MeterProvider([reader]))
    return trace.get_tracer("the user's own"), exporter, reader


@pytest.fixture
def spans(otel):
    otel[1].clear()
    return otel[1].get_finished_spans


@pytest.fixture
def clock():
    return belaydb.ManualClock()


def drain(app):
    app.run_worker(until_idle=True, poll_interval=0.01)


def points(reader, name):
    data = reader.get_metrics_data()
    found = [
        m
        for r in data.resource_metrics
        for s in r.scope_metrics
        if s.scope.name == "belaydb"
        for m in s.metrics
        if m.name == name
    ]
    return found[0].data.data_points if found else []


def test_spans_of_runs_and_steps(tmp_path, clock, otel, spans):
    tracer = otel[0]
    with belaydb.App(tmp_path / "t.db", clock=clock, telemetry=True) as app:

        @app.step(name="plain")
        def plain():
            with tracer.start_as_current_span("user's own"):
                return 1

        @app.transaction_step(name="tx")
        def tx(t):
            return 2

        @app.step(name="later")
        async def later():
            await asyncio.sleep(0)
            return 3

        @app.workflow(name="sync")
        def sync():
            return plain() + tx()

        @app.workflow(name="parallel")
        async def parallel():
            return await asyncio.gather(later(), later())

        app.start(sync, workflow_id="s")
        app.start(parallel, workflow_id="p")
        with tracer.start_as_current_span("around the worker"):
            drain(app)

    by_name = {s.name: s for s in spans()}
    run = by_name["run sync"]
    assert run.parent is None, "a trace of its own"
    assert run.attributes["belaydb.workflow_id"] == "s"
    assert run.attributes["belaydb.attempt"] == 1
    assert run.attributes["belaydb.outcome"] == "completed"
    assert by_name["step plain"].parent.span_id == run.context.span_id
    assert by_name["step plain"].attributes["belaydb.step_position"] == "0"
    assert by_name["step tx"].parent.span_id == run.context.span_id
    assert by_name["user's own"].parent.span_id == by_name["step plain"].context.span_id
    assert by_name["run parallel"].parent is None
    both = [s for s in spans() if s.name == "step later"]
    assert len(both) == 2
    assert {s.parent.span_id for s in both} == {by_name["run parallel"].context.span_id}


def test_replays_suspensions_and_errors(tmp_path, clock, otel, spans):
    reader = otel[2]
    with belaydb.App(tmp_path / "t.db", clock=clock, telemetry=True) as app:

        @app.step(name="once")
        def once():
            return SECRET

        @app.step(name="bad", retry=belaydb.Retry(max_attempts=2, initial_backoff=1.0))
        def bad(x):
            raise KeyError(x)

        @app.workflow(name="flaky")
        def flaky():
            once()
            belaydb.sleep(5)
            bad(SECRET)

        app.start(flaky, workflow_id="unique-run-id")
        for _ in range(3):
            drain(app)
            clock.advance(10)

    seen = [(s.name, s.attributes["belaydb.outcome"]) for s in spans()]
    assert seen == [
        ("step once", "ok"),
        ("run flaky", "suspended"),  # the sleep
        ("step bad", "error"),
        ("run flaky", "suspended"),  # the delay before the retry
        ("step bad", "error"),
        ("run flaky", "failed"),
    ]
    last = spans()[-1]
    assert not last.status.is_ok
    assert spans()[2].attributes["error.type"] == "KeyError"
    assert SECRET not in "".join(s.to_json() for s in spans())

    steps = [p for p in points(reader, "belaydb.step.duration") if "bad" in str(p.attributes)]
    assert [(p.count, dict(p.attributes)) for p in steps] == [
        (
            2,
            {
                "belaydb.workflow": "flaky",
                "belaydb.step": "bad",
                "belaydb.outcome": "error",
                "error.type": "KeyError",
            },
        )
    ]
    runs = [p for p in points(reader, "belaydb.run.duration") if "flaky" in str(p.attributes)]
    assert {p.attributes["belaydb.outcome"]: p.count for p in runs} == {"suspended": 2, "failed": 1}
    assert "unique-run-id" not in str(runs) + str(steps)


def test_a_step_that_says_not_yet_is_no_error(tmp_path, clock, spans):
    looks = []

    def say():
        looks.append(1)
        if len(looks) % 2 == 1:
            raise belaydb.NotYet(1)

    with belaydb.App(tmp_path / "t.db", clock=clock, telemetry=True) as app:
        look = app.step(name="look")(say)
        look_tx = app.transaction_step(name="look tx")(lambda t: say())

        @app.workflow(name="looks")
        def flow():
            look()
            look_tx()

        app.start(flow)
        for _ in range(3):
            drain(app)
            clock.advance(1)
    steps = [s for s in spans() if s.name.startswith("step look")]
    assert [(s.name, s.attributes["belaydb.outcome"]) for s in steps] == [
        ("step look", "not_yet"),
        ("step look", "ok"),
        ("step look tx", "not_yet"),
        ("step look tx", "ok"),
    ]
    assert all("error.type" not in s.attributes and s.status.is_ok for s in steps)


def test_every_kind_of_step_reports_its_error(tmp_path, spans):
    with belaydb.App(tmp_path / "t.db", telemetry=True) as app:
        once = belaydb.Retry(max_attempts=1)

        @app.transaction_step(name="tx", retry=once)
        def tx(t):
            raise KeyError(SECRET)

        @app.step(name="later", retry=once, timeout=0.01)
        async def later():
            await asyncio.sleep(10)

        @app.workflow(name="one")
        def one():
            tx()

        @app.workflow(name="two")
        async def two():
            await later()

        app.start(one)
        app.start(two)
        drain(app)
    errors = {s.name: s.attributes.get("error.type") for s in spans() if s.name[:4] == "step"}
    assert errors == {"step tx": "KeyError", "step later": "TimeoutError"}
    assert not any(s.status.is_ok for s in spans())
    assert SECRET not in "".join(s.to_json() for s in spans())


def test_the_span_of_a_transaction_step_includes_the_commit(tmp_path, spans):
    with belaydb.App(tmp_path / "t.db", telemetry=True) as app:
        with app.transaction() as t:
            t.execute("CREATE TABLE parent (id INTEGER PRIMARY KEY)")
            t.execute(
                "CREATE TABLE child"
                " (id INTEGER REFERENCES parent (id) DEFERRABLE INITIALLY DEFERRED)"
            )

        @app.transaction_step(name="orphan", retry=belaydb.Retry(max_attempts=1))
        def orphan(t):
            t.execute("INSERT INTO child VALUES (1)")

        @app.transaction_step(name="odd")
        def odd(t):
            return object()  # can't be stored: raised into the workflow

        @app.workflow(name="c")
        def c():
            orphan()

        @app.workflow(name="d")
        def d():
            odd()

        app.start(c)
        app.start(d)
        drain(app)
    errors = {s.name: s.attributes.get("error.type") for s in spans() if s.name[:4] == "step"}
    assert errors == {"step orphan": "SqlError", "step odd": "TypeError"}


def test_nothing_is_recorded_unless_asked_for(tmp_path, spans):
    with belaydb.App(tmp_path / "t.db") as app:

        @app.workflow()
        def flow():
            return 1

        app.start(flow)
        drain(app)
    assert spans() == ()


def test_broken_telemetry_fails_no_run(tmp_path, spans, monkeypatch, caplog):
    with belaydb.App(tmp_path / "t.db", telemetry=True) as app:

        class Broken:
            def __getattr__(self, name):
                raise RuntimeError(SECRET)

        monkeypatch.setattr(app._telemetry, "tracer", Broken())
        monkeypatch.setattr(app._telemetry, "step_duration", Broken())

        @app.step()
        def one():
            return 1

        @app.workflow()
        def flow():
            return one()

        handle = app.start(flow)
        with caplog.at_level(logging.WARNING, logger="belaydb"):
            drain(app)
        assert handle.result(timeout=0) == 1
    assert [r.belaydb["event"] for r in caplog.records] == ["telemetry_failed"]
    assert SECRET not in caplog.text


def test_a_missing_api_is_reported_at_once(tmp_path, monkeypatch):
    monkeypatch.setitem(sys.modules, "opentelemetry", None)
    with pytest.raises(ImportError, match=r"belaydb\[otel\]"):
        belaydb.App(tmp_path / "t.db", telemetry=True)
    assert not (tmp_path / "t.db").exists()
    with warnings.catch_warnings(), belaydb.App(tmp_path / "t.db"):
        pass  # without telemetry it isn't needed
    with pytest.raises(TypeError, match="telemetry"):
        belaydb.App(tmp_path / "t.db", telemetry="yes")  # type: ignore[arg-type]


def test_a_round_that_ends_is_continued_not_completed(tmp_path, clock, spans):
    with belaydb.App(tmp_path / "t.db", clock=clock, telemetry=True) as app:

        @app.workflow(name="rounds")
        def rounds(n):
            if n < 3:
                belaydb.continue_as_new(n + 1)

        app.start(rounds, 1)
        drain(app)
    outcomes = [s.attributes["belaydb.outcome"] for s in spans()]
    assert outcomes == ["continued", "continued", "completed"]
