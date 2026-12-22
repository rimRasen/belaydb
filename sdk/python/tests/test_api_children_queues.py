"""Child workflows and queues (API.md sections 13, 14; G12, G13)."""

from __future__ import annotations

import asyncio
import threading
import time

import pytest

import belaydb


@pytest.fixture
def clock():
    return belaydb.ManualClock()


@pytest.fixture
def app(tmp_path, clock):
    return belaydb.App(tmp_path / "c.db", clock=clock)


def drain(app, **kwargs):
    app.run_worker(until_idle=True, poll_interval=0.01, **kwargs)


# ---------------------------------------------------------------- children


@pytest.mark.parametrize("concurrency", [1, 4])
def test_parent_gets_results(app, concurrency):
    @app.workflow()
    def double(n, plus=0):
        return 2 * n + plus

    @app.workflow()
    def sync_parent():
        children = [belaydb.start_child(double, n, plus=1) for n in range(3)]
        return [c.workflow_id for c in children] + [c.result() for c in children]

    @app.workflow()
    async def async_parent():
        async def one(n):
            child = await belaydb.start_child_async(double, n)
            return await child.result_async()

        return await asyncio.gather(*(one(n) for n in range(5)))

    s = app.start(sync_parent, workflow_id="s")
    a = app.start(async_parent, workflow_id="a")
    drain(app, concurrency=concurrency)
    assert s.result(timeout=0) == ["s/0", "s/1", "s/2", 1, 3, 5]
    assert a.result(timeout=0) == [0, 2, 4, 6, 8]


def test_child_errors_reach_the_parent(app):
    @app.workflow()
    def bad():
        raise ValueError("no")

    @app.workflow()
    def forever():
        belaydb.recv()

    @app.workflow()
    def parent():
        seen = []
        for wait in (
            lambda: belaydb.start_child(bad).result(),
            lambda: belaydb.start_child(forever).result(timeout=0),
            lambda: belaydb.ChildHandle("nobody").result(),
            lambda: belaydb.ChildHandle("cancelled").result(),
        ):
            try:
                wait()
            except belaydb.BelayError as e:
                seen.append([type(e).__name__, getattr(e, "error_type", None)])
        return seen

    app.start(forever, workflow_id="cancelled").cancel()
    h = app.start(parent)
    drain(app)
    assert h.result(timeout=0) == [
        ["WorkflowFailedError", "ValueError"],
        ["WaitTimeoutError", None],
        ["NotFoundError", None],
        ["WorkflowCancelledError", None],
    ]


def test_g13_child_ids(app):
    @app.workflow()
    def child(n):
        return n

    @app.workflow()
    def other(n):
        return n

    @app.workflow()
    def parent():
        first = belaydb.start_child(child, 1, workflow_id="fixed")
        same = belaydb.start_child(child, 1, workflow_id="fixed")
        out = [first.result(), same.result()]
        for fn, n in ((child, 2), (other, 1)):
            try:
                belaydb.start_child(fn, n, workflow_id="fixed")
            except belaydb.WorkflowConflictError as e:
                out.append(e.requested_name.rpartition(".")[2])
        return out

    h = app.start(parent)
    drain(app)
    assert h.result(timeout=0) == [1, 1, "child", "other"]


def test_g13_one_child_per_call_over_replays(app, clock):
    @app.workflow()
    def child():
        return 1

    @app.workflow()
    def parent():
        c = belaydb.start_child(child)
        belaydb.sleep(1)
        return c.result()

    h = app.start(parent)
    drain(app)
    clock.advance(1)
    drain(app)
    assert h.result(timeout=0) == 1
    assert len(app._engine.list()) == 2


def test_g13_cancel_reaches_children(app):
    @app.workflow()
    def leaf():
        belaydb.recv()

    @app.workflow()
    def middle():
        belaydb.start_child(leaf, workflow_id="leaf").result()

    @app.workflow()
    def top():
        belaydb.start_child(middle, workflow_id="middle").result()

    h = app.start(top)
    drain(app)
    h.cancel()
    assert app.handle("leaf").status() == "cancelled"
    assert app.handle("middle").status() == "cancelled"


def test_retry_child_then_parent(app):
    broken = [True]

    @app.workflow()
    def child():
        if broken[0]:
            raise ValueError("broken")
        return "ok"

    @app.workflow()
    def parent():
        return belaydb.start_child(child, workflow_id="c").result()

    h = app.start(parent)
    drain(app)
    assert h.status() == "failed"
    broken[0] = False
    app.handle("c").retry()
    h.retry()
    drain(app)
    assert h.result(timeout=0) == "ok"


def test_start_child_checks_its_arguments(app):
    @app.workflow()
    def child():
        return 1

    @app.workflow()
    def parent():
        for bad in (
            lambda: belaydb.start_child(len),
            lambda: belaydb.start_child(child, workflow_id=3),
            lambda: belaydb.start_child(child, queue=3),
        ):
            with pytest.raises(TypeError):
                bad()
        with pytest.raises(ValueError):
            belaydb.start_child(child, queue="nope")
        return "ok"

    with pytest.raises(belaydb.NotInWorkflowError):
        belaydb.start_child(child)
    h = app.start(parent)
    drain(app)
    assert h.result(timeout=0) == "ok"


# ---------------------------------------------------------------- queues


def test_g12_max_running(app):
    app.queue("q", max_running=2)
    lock, now, most = threading.Lock(), [0], [0]

    @app.workflow()
    def wf():
        with lock:
            now[0] += 1
            most[0] = max(most[0], now[0])
        time.sleep(0.02)
        with lock:
            now[0] -= 1

    handles = [app.start(wf, queue="q") for _ in range(8)]
    drain(app, concurrency=6)
    assert [h.status() for h in handles] == ["completed"] * 8
    assert most[0] == 2


def test_g12_rate(app, clock):
    app.queue("q", rate=(2, 60))

    @app.workflow()
    def wf():
        return 1

    handles = [app.start(wf, workflow_id=f"r{i}", queue="q") for i in range(3)]
    drain(app)
    assert [h.status() for h in handles] == ["completed", "completed", "pending"]
    clock.advance(60)
    drain(app)
    assert handles[2].status() == "completed"


def test_parent_and_children_share_a_queue_of_one(app):
    app.queue("q", max_running=1)

    @app.workflow()
    def child(n):
        return n

    @app.workflow()
    def parent():
        return [belaydb.start_child(child, n, queue="q").result() for n in range(3)]

    h = app.start(parent, queue="q")
    drain(app)
    assert h.result(timeout=0) == [0, 1, 2]


def test_queue_arguments(app):
    @app.workflow()
    def wf():
        return 1

    with pytest.raises(ValueError):
        app.start(wf, queue="unknown")
    with pytest.raises(TypeError):
        app.start(wf, queue=1)
    for kwargs in ({"max_running": 0}, {"rate": (0, 1)}, {"rate": (1, 0)}):
        with pytest.raises(ValueError):
            app.queue("q", **kwargs)
    with pytest.raises(TypeError):
        app.queue("q", max_running=1.5)
