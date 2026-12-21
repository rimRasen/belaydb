"""SDK tests: runs, steps, payloads and workers that misbehave (API.md 2-6)."""

from __future__ import annotations

import multiprocessing
import sys
import threading
import time

import pytest

import belaydb


@pytest.fixture
def clock():
    return belaydb.ManualClock()


@pytest.fixture
def app(tmp_path, clock):
    a = belaydb.App(tmp_path / "limits.db", clock=clock)
    yield a
    a.close()


def drain(app):
    app.run_worker(until_idle=True, poll_interval=0.01)


class EngineProxy:
    """Counts calls to the engine, and can make one method fail."""

    def __init__(self, engine):
        self._engine = engine
        self.calls = {}
        self.fail = {}

    def __getattr__(self, name):
        target = getattr(self._engine, name)
        if not callable(target):
            return target

        def call(*args, **kwargs):
            self.calls[name] = self.calls.get(name, 0) + 1
            if self.fail.get(name, 0) > 0:
                self.fail[name] -= 1
                raise belaydb.StorageError("injected")
            return target(*args, **kwargs)

        return call


# ---------------------------------------------------------------- divergence


def test_g10_changed_step_waiting_for_retry_does_not_run_the_new_step(app, clock):
    changed = {"on": False}
    ran = []

    @app.step(retry=belaydb.Retry(max_attempts=3, initial_backoff=1.0))
    def charge():
        raise ValueError("boom")

    @app.step()
    def refund():
        ran.append("refund")

    @app.workflow()
    def wf():
        (refund if changed["on"] else charge)()

    h = app.start(wf)
    drain(app)
    changed["on"] = True
    clock.advance(10)
    drain(app)
    with pytest.raises(belaydb.WorkflowFailedError) as info:
        h.result(timeout=0)
    assert info.value.error_type == "DivergenceError"
    assert ran == []


def test_g10_replay_that_drops_recorded_steps_fails_the_run(app, clock):
    changed = {"on": False}

    @app.step()
    def a():
        return "a"

    @app.step(name="b")
    def b():
        return "b"

    @app.workflow()
    def wf():
        a()
        if not changed["on"]:
            b()
            belaydb.sleep(1)
        return "done"

    h = app.start(wf)
    drain(app)
    changed["on"] = True
    clock.advance(1)
    drain(app)
    with pytest.raises(belaydb.WorkflowFailedError) as info:
        h.result(timeout=0)
    assert info.value.error_type == "DivergenceError"
    assert "'b' at step 1" in info.value.message


# -------------------------------------------------------------------- limits


def test_run_that_keeps_killing_its_worker_fails(app, clock):
    @app.workflow()
    def wf():
        return 1

    h = app.start(wf)
    for _ in range(50):  # each claim stands for a worker process that died
        app._engine.claim("dead", 1)
        clock.advance(app.lease_seconds)
    drain(app)
    with pytest.raises(belaydb.WorkflowFailedError) as info:
        h.result(timeout=0)
    assert info.value.error_type == "RecoveryLimitError"
    assert "without finishing a step" in info.value.message


BIG = "x" * (2 * 1024 * 1024 + 1)


def test_oversized_payloads_are_refused(app):
    seen = []

    @app.step()
    def big_step():
        return BIG

    @app.workflow()
    def catches():
        try:
            big_step()
        except Exception as e:
            seen.append(type(e).__name__)
        return "ok"

    @app.workflow()
    def returns_big(x=None):
        return BIG

    with pytest.raises(belaydb.BelayError):
        app.start(returns_big, BIG, workflow_id="big-input")
    with pytest.raises(belaydb.NotFoundError):
        app.handle("big-input").status()
    h1, h2 = app.start(catches), app.start(returns_big)
    drain(app)
    assert h1.result(timeout=0) == "ok"
    assert seen == ["PayloadTooLargeError"]
    with pytest.raises(belaydb.WorkflowFailedError) as info:
        h2.result(timeout=0)
    assert info.value.error_type == "PayloadTooLargeError"


def test_huge_error_messages_are_cut_not_lost(app):
    @app.step()
    def fails():
        raise ValueError("start " + "\N{SNOWMAN}" * 3_000_000)

    @app.workflow()
    def wf():
        fails()

    h = app.start(wf)
    drain(app)
    with pytest.raises(belaydb.WorkflowFailedError) as info:
        h.result(timeout=0)
    assert info.value.error_type == "StepError"
    assert "start" in info.value.message
    assert len(info.value.message) < 20_000


def test_infinite_sleep_is_a_value_error(app):
    @app.workflow()
    def wf():
        try:
            belaydb.sleep(float("inf"))
        except ValueError:
            return "ValueError"

    h = app.start(wf)
    drain(app)
    assert h.result(timeout=0) == "ValueError"


@pytest.mark.filterwarnings("error")
def test_g2_same_id_with_other_input_warns(app):
    @app.workflow()
    def wf(x):
        return x

    app.start(wf, 1, workflow_id="id")
    app.start(wf, 1, workflow_id="id")  # same input: silent (warnings are errors here)
    with pytest.warns(UserWarning, match="different input"):
        h = app.start(wf, 2, workflow_id="id")
    drain(app)
    assert h.result(timeout=0) == 1


# -------------------------------------------------------------------- worker


def test_storage_error_from_next_wake_at_does_not_stop_the_worker(app):
    @app.workflow()
    def wf():
        return 1

    engine = app._engine_obj = EngineProxy(app._engine)
    engine.fail["next_wake_at"] = 1
    stop = threading.Event()
    t = threading.Thread(
        target=app.run_worker, kwargs=dict(stop=stop, poll_interval=0.01), daemon=True
    )
    t.start()
    end = time.monotonic() + 5
    while not engine.calls.get("next_wake_at") and time.monotonic() < end:
        time.sleep(0.005)
    assert app.start(wf).result(timeout=5) == 1
    stop.set()
    t.join(5)
    assert not t.is_alive()


def test_full_worker_does_not_poll_fast_while_a_timer_is_due(app, clock):
    release, entered = threading.Event(), threading.Event()

    @app.step()
    def slow():
        entered.set()
        release.wait(10)

    @app.workflow()
    def sleeper():
        belaydb.sleep(1)

    @app.workflow()
    def busy():
        slow()

    app.start(sleeper)
    drain(app)
    engine = app._engine_obj = EngineProxy(app._engine)
    b = app.start(busy)
    stop = threading.Event()
    t = threading.Thread(
        target=app.run_worker,
        kwargs=dict(stop=stop, concurrency=1, poll_interval=0.1),
        daemon=True,
    )
    t.start()
    assert entered.wait(5)
    clock.advance(1)  # the sleeper is due, but the only slot is taken
    time.sleep(0.2)  # let the worker see the due timer
    before = sum(engine.calls.get(m, 0) for m in ("claim", "next_wake_at"))
    time.sleep(0.5)
    polls = sum(engine.calls.get(m, 0) for m in ("claim", "next_wake_at")) - before
    release.set()
    b.result(timeout=5)
    stop.set()
    t.join(5)
    assert polls <= 15  # two calls per poll_interval, not one every 5 ms


# --------------------------------------------------------------------- retry


def test_g7_retry_continues_a_failed_run_after_a_bad_deploy(app, clock):
    bad = {"on": False}
    ran = []

    @app.step()
    def a():
        ran.append("a")
        return 1

    @app.step()
    def wrong():
        ran.append("wrong")

    @app.step()
    def flaky():
        ran.append("flaky")
        if ran.count("flaky") == 1:
            raise ValueError("boom")
        return 2

    @app.workflow()
    def wf():
        x = (wrong if bad["on"] else a)()
        belaydb.sleep(1)
        return x + flaky()

    h = app.start(wf)
    with pytest.raises(belaydb.NotFailedError):
        h.retry()
    drain(app)
    bad["on"] = True  # a bad deploy, while the run sleeps
    clock.advance(1)
    drain(app)
    assert h.status() == "failed"
    bad["on"] = False  # rolled back
    h.retry()
    assert h.status() == "pending"
    drain(app)
    with pytest.raises(belaydb.WorkflowFailedError):
        h.result(timeout=0)  # this time the step itself failed
    h.retry()
    drain(app)
    assert h.result(timeout=0) == 3
    assert ran == ["a", "flaky", "flaky"]
    with pytest.raises(belaydb.NotFailedError):
        h.retry()
    with pytest.raises(belaydb.NotFoundError):
        app.handle("nope").retry()


def test_app_rejects_bad_limits(tmp_path):
    for kwargs in ({"max_recoveries": -1}, {"max_payload_bytes": 1000}):
        with pytest.raises(ValueError):
            belaydb.App(tmp_path / "x.db", **kwargs)
    with pytest.raises(TypeError):
        belaydb.App(tmp_path / "x.db", max_recoveries=1.5)


def test_async_workflow_dropping_a_step_fails_but_cancelled_branch_does_not(app, clock):
    import asyncio

    changed = {"on": False}

    @app.step()
    async def quick(x):
        return x

    @app.workflow()
    async def drops():
        if not changed["on"]:
            await quick(1)
        await belaydb.sleep_async(1) if not changed["on"] else None
        return "done"

    @app.workflow()
    async def cancels():
        async def branch():
            for i in range(3):
                await quick(i)

        task = asyncio.create_task(branch())
        if not changed["on"]:
            await task
            await belaydb.sleep_async(1)
        else:
            task.cancel()
            await belaydb.sleep_async(1)
        return "done"

    h1, h2 = app.start(drops), app.start(cancels)
    drain(app)
    changed["on"] = True
    clock.advance(1)
    drain(app)
    with pytest.raises(belaydb.WorkflowFailedError) as info:
        h1.result(timeout=0)
    assert info.value.error_type == "DivergenceError"
    assert h2.result(timeout=0) == "done"


# ---------------------------------------------------------------------- fork


def _use_app_in_child(app, results):
    seen = []
    for use in (
        lambda: app.handle("x").status(),
        lambda: app._engine.claim("w", 1),
        lambda: app.run_worker(until_idle=True),
    ):
        try:
            use()
            seen.append("no error")
        except belaydb.StorageError as e:
            seen.append("forked" if "forked" in str(e) else str(e))
    app.close()  # must neither hang nor touch the parent's connections
    seen.append("closed")
    results.put(seen)


@pytest.mark.skipif(sys.platform == "win32", reason="Windows has no fork")
@pytest.mark.filterwarnings("ignore::DeprecationWarning")
def test_using_an_app_after_fork_fails_loudly(app):
    @app.workflow()
    def wf():
        return 1

    app.start(wf, workflow_id="x")
    ctx = multiprocessing.get_context("fork")
    results = ctx.Queue()
    child = ctx.Process(target=_use_app_in_child, args=(app, results))
    child.start()
    try:
        assert results.get(timeout=20) == ["forked", "forked", "forked", "closed"]
        child.join(10)
        assert child.exitcode == 0
    finally:
        child.kill()
    drain(app)  # the parent is unaffected
    assert app.handle("x").result(timeout=0) == 1
