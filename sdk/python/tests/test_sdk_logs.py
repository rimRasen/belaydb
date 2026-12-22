"""Structured log records and the JSON formatter (API.md section 6)."""

import asyncio
import gc
import json
import logging

import pytest

import belaydb

RUN_KEYS = {"workflow_id", "workflow", "attempt", "worker_id"}


@pytest.fixture
def app(tmp_path):
    clock = belaydb.ManualClock(1_767_225_600_000)
    with belaydb.App(tmp_path / "log.db", clock=clock) as app:
        app.test_clock = clock
        yield app


def events(caplog):
    return [r.belaydb for r in caplog.records if r.name == "belaydb"]


def test_every_record_is_an_event_with_the_facts_as_fields(app, caplog):
    caplog.set_level(logging.DEBUG, logger="belaydb")

    @app.step(name="flaky", retry=belaydb.Retry(max_attempts=2, initial_backoff=1, max_backoff=1))
    def flaky():
        raise KeyError("secret-message")

    @app.workflow()
    def good():
        belaydb.sleep(1)

    @app.workflow(name="bad")
    def bad():
        flaky()

    app.start(good, workflow_id="g")
    app.start(bad, workflow_id="b")
    for _ in range(3):
        app.run_worker(until_idle=True)
        app.test_clock.advance(5)

    seen = events(caplog)
    assert len(seen) == len(caplog.records)
    of = lambda run: [e["event"] for e in seen if e.get("workflow_id") == run]  # noqa: E731
    assert of("g") == ["run_started", "run_suspended", "run_started", "run_completed"]
    assert of("b") == [
        "run_started",
        "step_retry",
        "run_suspended",
        "run_started",
        "step_failed",
        "run_failed",
    ]
    assert all(e.keys() >= RUN_KEYS for e in seen if "workflow_id" in e)
    retry = next(e for e in seen if e["event"] == "step_retry")
    assert (retry["step"], retry["step_name"], retry["failures"]) == ("0", "flaky", 1)
    assert (retry["workflow"], retry["error_type"]) == ("bad", "KeyError")
    assert retry["wake_at_ms"] > 1_767_225_600_000
    failed = next(e for e in seen if e["event"] == "run_failed")
    assert (failed["attempt"], failed["error_type"]) == (2, "StepError")
    # Nobody may be waiting for the result, so failing is not a quiet event.
    level = {r.belaydb["event"]: r.levelname for r in caplog.records}
    assert level["run_failed"] == "WARNING"
    assert level["run_completed"] == "INFO"
    assert "secret-message" not in repr(seen) + caplog.text


def test_diverged_run_says_why(app, caplog):
    names = iter(["one", "two"])

    @app.workflow()
    def wf():
        app.step(name=next(names))(lambda: 1)()
        belaydb.sleep(1)

    app.start(wf, workflow_id="d")
    app.run_worker(until_idle=True)
    app.test_clock.advance(2)
    app.run_worker(until_idle=True)
    diverged, failed = events(caplog)
    assert diverged["event"] == "run_diverged"
    assert "one" in diverged["error"] and "two" in diverged["error"]
    assert (failed["event"], failed["error_type"]) == ("run_failed", "DivergenceError")


def test_json_formatter_writes_one_object_per_line(app, caplog):
    caplog.set_level(logging.INFO, logger="belaydb")

    @app.workflow()
    def wf():
        pass

    app.start(wf, workflow_id="line\u2028break")
    app.run_worker(until_idle=True)
    formatter = belaydb.JsonLogFormatter()
    lines = [formatter.format(r) for r in caplog.records]
    assert all(len(line.splitlines()) == 1 for line in lines)
    done = next(e for e in map(json.loads, lines) if e["event"] == "run_completed")
    assert done["workflow_id"] == "line\u2028break"
    assert done["message"] == "run line\u2028break completed"
    assert (done["level"], done["logger"]) == ("INFO", "belaydb")
    assert done["time"].endswith("Z") and "T" in done["time"]


def test_json_formatter_takes_records_of_other_loggers():
    import sys

    try:
        raise ValueError("boom")
    except ValueError:
        info = sys.exc_info()
    record = logging.LogRecord("other", logging.ERROR, __file__, 1, "x %s", ("y",), info)
    entry = json.loads(belaydb.JsonLogFormatter().format(record))
    assert (entry["message"], entry["logger"]) == ("x y", "other")
    assert "ValueError: boom" in entry["exception"]
    assert "event" not in entry


@pytest.mark.parametrize("kind", ["signal", "signal in a group", "own error"])
def test_a_stopped_branch_nobody_waits_for_is_not_reported(tmp_path, caplog, kind):
    """asyncio logs exceptions of tasks that nobody awaited, whenever the
    garbage collector finds them. For belaydb's own stop signal that is a false
    alarm; an error of the workflow's code must still show up."""
    app = belaydb.App(tmp_path / "s.db")
    ended = []

    @app.step()
    async def lose_the_run():
        app.handle(belaydb.current_workflow_id()).cancel()

    @app.workflow()
    async def wf():
        go = asyncio.Event()

        async def branch():
            await go.wait()
            try:
                if kind == "own error":
                    raise ValueError("mine")
                if kind == "signal":
                    await belaydb.recv_async()
                async with asyncio.TaskGroup() as group:
                    group.create_task(belaydb.recv_async())
            except BaseException as e:
                ended.append(type(e).__name__)
                raise

        task = asyncio.create_task(branch())
        try:
            await lose_the_run()
        finally:
            go.set()
            await asyncio.wait([task])

    app.start(wf)
    app.run_worker(until_idle=True, poll_interval=0.01)
    gc.collect()
    name = {"signal": "_Abandoned", "signal in a group": "BaseExceptionGroup"}
    assert ended == [name.get(kind, "ValueError")]
    reported = [r.exc_info[0] for r in caplog.records if r.name == "asyncio"]
    assert reported == ([ValueError] if kind == "own error" else [])
