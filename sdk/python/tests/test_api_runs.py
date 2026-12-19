"""Acceptance tests for API.md section 4 (starting and observing runs).

Black-box, from sdk/python/API.md alone. G2 (idempotent start) is checked
through the public `app.start`.
"""

from __future__ import annotations

import time
import uuid

import pytest

import belaydb

FAST = 0.01


@pytest.fixture
def clock():
    return belaydb.ManualClock()


@pytest.fixture
def app(tmp_path, clock):
    a = belaydb.App(str(tmp_path / "runs.db"), clock=clock)
    yield a
    a.close()


def run(app):
    app.run_worker(until_idle=True, poll_interval=FAST)


# --- app.start ----------------------------------------------------------------


def test_s4_start_requires_a_decorated_workflow(app):
    def plain():
        return 1

    @app.step()
    def a_step():
        return 1

    with pytest.raises(TypeError):
        app.start(plain)
    with pytest.raises(TypeError):
        app.start(a_step)


def test_s4_start_only_records_the_run(app):
    calls = []

    @app.workflow()
    def wf():
        calls.append(1)
        return 1

    h = app.start(wf, workflow_id="rec-only")
    assert calls == []  # "a worker executes it"
    assert h.status() == "pending"
    assert h.workflow_id == "rec-only"
    run(app)
    assert calls == [1]
    assert h.status() == "completed"


def test_s4_default_workflow_id_is_uuid4(app):
    @app.workflow()
    def wf():
        return 1

    h1 = app.start(wf)
    h2 = app.start(wf)
    assert isinstance(h1.workflow_id, str)
    assert uuid.UUID(h1.workflow_id).version == 4
    assert h1.workflow_id != h2.workflow_id


def test_s4_g2_start_with_existing_id_does_not_create_second_run(app):
    calls = []

    @app.workflow()
    def wf(x):
        calls.append(x)
        return x

    h1 = app.start(wf, "first", workflow_id="same-id")
    h2 = app.start(wf, "second", workflow_id="same-id")
    assert h2.workflow_id == "same-id"
    run(app)
    assert calls == ["first"]  # one run, with the first input
    assert h1.result(timeout=5) == "first"
    assert h2.result(timeout=5) == "first"


def test_s4_g2_start_existing_finished_run_returns_it(app):
    @app.workflow()
    def wf():
        return "done"

    app.start(wf, workflow_id="fin")
    run(app)
    h = app.start(wf, workflow_id="fin")
    assert h.status() == "completed"
    assert h.result(timeout=5) == "done"


def test_s4_start_existing_id_of_other_workflow_conflicts(app):
    @app.workflow()
    def wf_a():
        return "a"

    @app.workflow()
    def wf_b():
        return "b"

    app.start(wf_a, workflow_id="taken")
    with pytest.raises(belaydb.WorkflowConflictError):
        app.start(wf_b, workflow_id="taken")
    run(app)
    assert app.handle("taken").result(timeout=5) == "a"


def test_s4_non_json_argument_raises_type_error_at_start(app):
    @app.workflow()
    def wf(x):
        return 1

    with pytest.raises(TypeError):
        app.start(wf, {1, 2}, workflow_id="bad-args")
    with pytest.raises(TypeError):
        app.start(wf, x=object(), workflow_id="bad-kwargs")
    # Nothing was recorded for the rejected starts.
    with pytest.raises(belaydb.NotFoundError):
        app.handle("bad-args").status()
    with pytest.raises(belaydb.NotFoundError):
        app.handle("bad-kwargs").status()


# --- WorkflowHandle ---------------------------------------------------------


def test_s4_handle_by_id(app):
    @app.workflow()
    def wf():
        return 7

    app.start(wf, workflow_id="by-id")
    h = app.handle("by-id")
    assert h.workflow_id == "by-id"
    assert h.status() == "pending"
    run(app)
    assert h.status() == "completed"
    assert h.result(timeout=5) == 7


def test_s4_status_of_unknown_id_raises_not_found(app):
    with pytest.raises(belaydb.NotFoundError):
        app.handle("no-such-run").status()


def test_s4_result_times_out_on_unfinished_run(app):
    @app.workflow()
    def wf():
        return 1

    h = app.start(wf)
    t0 = time.monotonic()
    with pytest.raises(TimeoutError):
        h.result(timeout=0.3, poll_interval=0.05)
    elapsed = time.monotonic() - t0
    assert 0.2 <= elapsed < 5
    # "Does not run the workflow itself."
    assert h.status() == "pending"


def test_s4_result_of_failed_run(app):
    @app.workflow()
    def wf():
        raise LookupError("missing thing")

    h = app.start(wf)
    run(app)
    with pytest.raises(belaydb.WorkflowFailedError) as info:
        h.result(timeout=5)
    assert info.value.error_type == "LookupError"
    assert info.value.message == "missing thing"


def test_s4_cancel_pending_run(app):
    calls = []

    @app.workflow()
    def wf():
        calls.append(1)
        return 1

    h = app.start(wf)
    h.cancel()
    assert h.status() == "cancelled"
    with pytest.raises(belaydb.WorkflowCancelledError):
        h.result(timeout=5)
    h.cancel()  # cancelling a cancelled run is a no-op
    assert h.status() == "cancelled"
    run(app)
    assert calls == []  # a cancelled run is never executed


def test_s4_cancel_finished_run_raises(app):
    @app.workflow()
    def ok():
        return 1

    @app.workflow()
    def bad():
        raise RuntimeError("x")

    h_ok = app.start(ok)
    h_bad = app.start(bad)
    run(app)
    with pytest.raises(belaydb.AlreadyFinishedError):
        h_ok.cancel()
    with pytest.raises(belaydb.AlreadyFinishedError):
        h_bad.cancel()
    assert h_ok.status() == "completed"
    assert h_bad.status() == "failed"


def test_s4_cancel_suspended_run_stops_it(app, clock):
    after = []

    @app.step()
    def later():
        after.append(1)
        return 1

    @app.workflow()
    def wf():
        belaydb.sleep(10)
        return later()

    h = app.start(wf)
    run(app)
    assert h.status() == "pending"
    h.cancel()
    clock.advance(20)
    run(app)
    assert h.status() == "cancelled"
    assert after == []


def test_s4_cancel_unknown_id_raises_not_found(app):
    with pytest.raises(belaydb.NotFoundError):
        app.handle("ghost").cancel()


def test_s4_history_records(app, clock):
    @app.step(name="one")
    def one():
        return {"n": 1}

    @app.step(name="two")
    def two():
        raise ValueError("second failed")

    @app.workflow()
    def wf():
        one()
        belaydb.sleep(30)
        try:
            two()
        except belaydb.StepError:
            pass
        return "end"

    h = app.start(wf)
    assert h.history() == []
    t0 = clock.now_ms()
    run(app)
    clock.advance(30)
    run(app)
    assert h.result(timeout=5) == "end"
    hist = h.history()
    assert len(hist) == 3
    r0, r1, r2 = hist
    assert (r0.index, r0.name, r0.ok, r0.value) == (0, "one", True, {"n": 1})
    assert r1.index == 1
    assert r1.value == {"sleep_until_ms": t0 + 30_000}
    assert (r2.index, r2.name, r2.ok) == (2, "two", False)
    assert r2.value == {"type": "ValueError", "message": "second failed"}


def test_s4_history_of_unknown_id_raises_not_found(app):
    with pytest.raises(belaydb.NotFoundError):
        app.handle("ghost").history()
