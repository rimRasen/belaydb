"""Deleting old runs (API.md section 16; G14)."""

from __future__ import annotations

import logging
import threading
import time

import pytest

import belaydb
from belaydb import _worker

HOUR = 3600.0


@pytest.fixture
def clock():
    return belaydb.ManualClock()


def define(app):
    @app.step()
    def one():
        return 1

    @app.workflow()
    def flow(fail=False):
        one()
        if fail:
            raise ValueError("no")
        return "done"

    return flow


def drain(app):
    app.run_worker(until_idle=True, poll_interval=0.01)


def exists(app, workflow_id):
    try:
        app.handle(workflow_id).status()
    except belaydb.NotFoundError:
        return False
    return True


def test_g14_prune_deletes_old_finished_runs(tmp_path, clock):
    with belaydb.App(tmp_path / "p.db", clock=clock) as app:
        flow = define(app)
        app.start(flow, workflow_id="ok")
        app.start(flow, True, workflow_id="bad")
        drain(app)
        app.start(flow, workflow_id="open")
        clock.advance(HOUR - 1)
        assert app.prune(older_than=HOUR, failed=True) == 0
        clock.advance(1)
        assert app.prune(older_than=HOUR) == 1
        assert [exists(app, i) for i in ("ok", "bad", "open")] == [False, True, True]
        assert app.prune(older_than=HOUR, failed=True) == 1
        assert [exists(app, i) for i in ("bad", "open")] == [False, True]

        # The id is free again: this is a new run.
        handle = app.start(flow, workflow_id="ok")
        assert handle.status() == "pending"
        drain(app)
        assert handle.result(timeout=0) == "done"
        for i in range(150):  # more than one batch
            app.start(flow, workflow_id=f"run-{i}")
        drain(app)
        assert app.prune(older_than=0) == 152


def test_prune_arguments_and_place(tmp_path, clock):
    with belaydb.App(tmp_path / "p.db", clock=clock) as app:
        with pytest.raises(TypeError):
            app.prune()  # type: ignore[call-arg]
        for wrong in ("30", None, True, False):
            with pytest.raises(TypeError):
                app.prune(older_than=wrong)  # type: ignore[arg-type]
        for wrong in (-1, float("nan"), float("inf")):
            with pytest.raises(ValueError):
                app.prune(older_than=wrong)
        with pytest.raises(TypeError):
            app.prune(older_than=1, failed="yes")  # type: ignore[arg-type]
        for wrong in (0, -1):
            with pytest.raises(ValueError, match="retention"):
                belaydb.App(tmp_path / "q.db", retention=wrong)

        @app.workflow()
        def bad():
            app.prune(older_than=1)

        handle = app.start(bad)
        drain(app)
        with pytest.raises(belaydb.WorkflowFailedError, match="workflow code"):
            handle.result(timeout=0)


def test_g14_workers_prune_with_retention(tmp_path, clock, caplog):
    caplog.set_level(logging.INFO, logger="belaydb")
    path = tmp_path / "p.db"
    with belaydb.App(path, clock=clock) as app:
        flow = define(app)
        for i in range(230):  # more than one batch
            app.start(flow, workflow_id=f"run-{i}")
        app.start(flow, True, workflow_id="bad")
        drain(app)
        clock.advance(HOUR)
        drain(app)
        assert exists(app, "run-0"), "nothing is deleted unless it is asked for"
    with belaydb.App(path, clock=clock, retention=HOUR + 1) as app:
        define(app)
        drain(app)
        assert exists(app, "run-0")
    with belaydb.App(path, clock=clock, retention=HOUR) as app:
        define(app)
        drain(app)
        assert not any(exists(app, f"run-{i}") for i in range(230))
        assert exists(app, "bad"), "a failed run may still be retried"
    pruned = [r.belaydb for r in caplog.records if r.belaydb["event"] == "runs_pruned"]
    assert sum(e["runs"] for e in pruned) == 230


def test_g14_a_running_worker_keeps_pruning(tmp_path, clock, monkeypatch):
    monkeypatch.setattr(_worker, "_PRUNE_INTERVAL", 0.05)
    with belaydb.App(tmp_path / "p.db", clock=clock, retention=HOUR) as app:
        flow = define(app)
        stop = threading.Event()
        # It looks for new runs only every 30 seconds, but for old ones in time.
        worker = threading.Thread(target=app.run_worker, kwargs={"poll_interval": 30, "stop": stop})
        app.start(flow, workflow_id="a")
        worker.start()
        try:
            assert app.handle("a").result(timeout=10) == "done"
            clock.advance(HOUR)
            end = time.monotonic() + 10
            while exists(app, "a"):
                assert time.monotonic() < end
                time.sleep(0.01)
        finally:
            stop.set()
            worker.join()


def test_a_worker_whose_run_was_pruned_drops_it(tmp_path, clock, caplog):
    """It stalled, another one finished the run, and that was deleted (D192)."""
    caplog.set_level(logging.DEBUG, logger="belaydb")
    path = tmp_path / "p.db"
    inside, go = threading.Event(), threading.Event()

    def define(app, wait):
        @app.step()
        def step():
            if wait:
                inside.set()
                assert go.wait(20)

        @app.workflow()
        def flow():
            step()

        return flow

    with belaydb.App(path, clock=clock, lease_seconds=60) as slow:
        flow = define(slow, True)
        with belaydb.App(path, clock=clock, lease_seconds=60) as fast:
            define(fast, False)
            slow.start(flow, workflow_id="a")
            stop = threading.Event()
            # With a second slot it could take its own expired run back.
            worker = threading.Thread(
                target=slow.run_worker, kwargs={"stop": stop, "concurrency": 1}
            )
            worker.start()
            try:
                assert inside.wait(10)
                clock.advance(61)
                drain(fast)
                assert fast.prune(older_than=0) == 1
            finally:
                go.set()
                stop.set()
                worker.join()
            assert not exists(fast, "a")
    seen = [r.belaydb["event"] for r in caplog.records]
    assert "lease_lost" in seen
    assert "engine_error" not in seen and "release_failed" not in seen
