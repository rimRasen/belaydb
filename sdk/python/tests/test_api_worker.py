"""Acceptance tests for API.md section 6 (workers).

Black-box, from sdk/python/API.md alone. Threads are used only where the
spec's behaviour is about concurrency (stop event, cancel during execution);
every wait has a bound so a broken SDK fails instead of hanging.
"""

from __future__ import annotations

import logging
import threading
import time

import pytest

import belaydb

FAST = 0.01


@pytest.fixture
def clock():
    return belaydb.ManualClock()


@pytest.fixture
def app(tmp_path, clock):
    a = belaydb.App(tmp_path / "worker.db", clock=clock)
    yield a
    a.close()


def run(app, **kw):
    app.run_worker(until_idle=True, poll_interval=FAST, **kw)


def test_s6_until_idle_returns_with_nothing_to_do(app):
    t0 = time.monotonic()
    run(app)
    assert time.monotonic() - t0 < 5


def test_s6_until_idle_runs_every_runnable_run(app):
    @app.workflow()
    def wf(i):
        return i * 2

    handles = [app.start(wf, i) for i in range(10)]
    run(app, concurrency=3)
    assert [h.result(timeout=5) for h in handles] == [i * 2 for i in range(10)]


def test_s6_until_idle_returns_while_runs_are_suspended(app, clock):
    @app.workflow()
    def sleeper():
        belaydb.sleep(100)
        return "late"

    @app.workflow()
    def quick():
        return "now"

    hs = app.start(sleeper)
    hq = app.start(quick)
    t0 = time.monotonic()
    run(app)
    assert time.monotonic() - t0 < 5  # did not wait for the 100 s deadline
    assert hq.result(timeout=5) == "now"
    assert hs.status() == "pending"
    clock.advance(100)
    run(app)  # "advance the clock and call again"
    assert hs.result(timeout=5) == "late"


def test_s6_exceptions_in_a_run_do_not_kill_the_worker(app):
    @app.workflow()
    def bad():
        raise RuntimeError("bad run")

    @app.workflow()
    def good():
        return "good"

    hb = [app.start(bad) for _ in range(3)]
    hg = [app.start(good) for _ in range(3)]
    run(app)
    assert all(h.status() == "failed" for h in hb)
    assert [h.result(timeout=5) for h in hg] == ["good"] * 3


def test_s6_divergence_fails_the_run(app, clock):
    # Determinism is violated on purpose: on replay, index 0 is a different
    # step. G10 / section 6: the run completes as failed with "DivergenceError".
    mode = {"first": True}
    ran = []

    @app.step(name="alpha")
    def alpha():
        ran.append("alpha")
        return 1

    @app.step(name="beta")
    def beta():
        ran.append("beta")
        return 2

    @app.workflow()
    def wf():
        if mode["first"]:
            alpha()
        else:
            beta()
        belaydb.sleep(5)
        return "unreachable on replay"

    h = app.start(wf)
    run(app)
    assert h.status() == "pending"
    mode["first"] = False
    clock.advance(5)
    run(app)
    assert h.status() == "failed"
    with pytest.raises(belaydb.WorkflowFailedError) as info:
        h.result(timeout=5)
    assert info.value.error_type == "DivergenceError"
    assert ran == ["alpha"]  # beta was never run in place of alpha's record


def test_s6_stop_event_returns_worker(app):
    @app.workflow()
    def wf():
        return "done"

    stop = threading.Event()
    t = threading.Thread(
        target=app.run_worker, kwargs=dict(poll_interval=0.02, stop=stop), daemon=True
    )
    t.start()
    try:
        h = app.start(wf)
        assert h.result(timeout=10, poll_interval=0.02) == "done"
    finally:
        stop.set()
        t.join(timeout=10)
    assert not t.is_alive()


def test_s6_stop_already_set_returns_promptly(app):
    stop = threading.Event()
    stop.set()
    t0 = time.monotonic()
    app.run_worker(poll_interval=0.02, stop=stop)
    assert time.monotonic() - t0 < 5


def test_s6_cancel_during_execution_abandons_the_run(app):
    # "A worker executing it stops at its next engine call": once cancelled,
    # the step in flight cannot record and the next step never runs.
    started = threading.Event()
    release = threading.Event()
    second = []

    @app.step()
    def blocking():
        started.set()
        release.wait(10)
        return 1

    @app.step()
    def next_step():
        second.append(1)
        return 2

    @app.workflow()
    def wf():
        blocking()
        next_step()
        return "finished"

    h = app.start(wf)
    t = threading.Thread(target=run, args=(app,), daemon=True)
    t.start()
    try:
        assert started.wait(10)
        h.cancel()
    finally:
        release.set()
        t.join(timeout=15)
    assert not t.is_alive()
    assert h.status() == "cancelled"
    assert second == []
    assert h.history() == []


def test_s6_concurrency_runs_sync_workflows_in_parallel(app):
    # With concurrency=2, two runs that each wait for the other can both
    # make progress (a barrier would deadlock with one thread).
    barrier = threading.Barrier(2, timeout=10)

    @app.step()
    def meet():
        barrier.wait()
        return "met"

    @app.workflow()
    def wf():
        return meet()

    h1, h2 = app.start(wf), app.start(wf)
    run(app, concurrency=2)
    assert h1.result(timeout=5) == "met" and h2.result(timeout=5) == "met"


def test_s6_payloads_are_never_logged(app, caplog):
    secret = "s3cr3t-payload-7f1c"

    @app.step()
    def s(x):
        return x + "-result"

    @app.step()
    def bad(x):
        raise ValueError(x + "-error")

    @app.workflow()
    def wf(x):
        s(x)
        try:
            bad(x)
        except belaydb.StepError:
            pass
        raise RuntimeError(x + "-wf-error")

    caplog.set_level(logging.DEBUG, logger="belaydb")
    h = app.start(wf, secret)
    run(app)
    assert h.status() == "failed"
    for rec in caplog.records:
        assert secret not in rec.getMessage()
        assert secret not in str(rec.args)
        if rec.exc_info:
            assert secret not in str(rec.exc_info[1])
