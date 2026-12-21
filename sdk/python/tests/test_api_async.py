"""Acceptance tests for API.md section 7 (async workflows and steps).

Black-box, from sdk/python/API.md alone.
"""

from __future__ import annotations

import asyncio
import inspect

import pytest

import belaydb

FAST = 0.01


@pytest.fixture
def clock():
    return belaydb.ManualClock()


@pytest.fixture
def app(tmp_path, clock):
    a = belaydb.App(tmp_path / "async.db", clock=clock)
    yield a
    a.close()


def run(app):
    app.run_worker(until_idle=True, poll_interval=FAST)


def test_s7_async_workflow_awaits_async_steps_and_calls_sync_steps(app):
    @app.step()
    async def fetch(x):
        await asyncio.sleep(0)
        return {"x": x, "t": (1, 2)}

    @app.step()
    def double(v):
        return v * 2

    @app.workflow()
    async def wf(x):
        got = await fetch(x)
        return [got, double(got["x"])]

    h = app.start(wf, 21)
    run(app)
    # Async step results are JSON round-tripped too (tuple -> list).
    assert h.result(timeout=10) == [{"x": 21, "t": [1, 2]}, 42]
    assert [r.index for r in h.history()] == [0, 1]


def test_s7_async_memoization_across_sleep_async(app, clock):
    counts = {"a": 0, "b": 0}

    @app.step()
    async def a():
        counts["a"] += 1
        return "A"

    @app.step()
    async def b(x):
        counts["b"] += 1
        return x + "B"

    @app.workflow()
    async def wf():
        x = await a()
        await belaydb.sleep_async(30)
        return await b(x)

    h = app.start(wf)
    run(app)
    assert h.status() == "pending"
    clock.advance(30)
    run(app)
    assert h.result(timeout=10) == "AB"
    assert counts == {"a": 1, "b": 1}
    assert set(h.history()[1].value) == {"sleep_until_ms"}


def test_s7_async_sleep_zero_and_negative(app):
    @app.workflow()
    async def wf():
        await belaydb.sleep_async(0)
        try:
            await belaydb.sleep_async(-1)
        except ValueError:
            return "ValueError"
        return "slept"

    h = app.start(wf)
    run(app)
    assert h.result(timeout=10) == "ValueError"


def test_s7_async_suspension_not_swallowed(app, clock):
    @app.workflow()
    async def wf():
        try:
            await belaydb.sleep_async(5)
        except Exception:  # noqa: BLE001 - this is the point of the test
            return "swallowed"
        return "slept"

    h = app.start(wf)
    run(app)
    assert h.status() == "pending"
    clock.advance(5)
    run(app)
    assert h.result(timeout=10) == "slept"


def test_s7_async_retry_then_step_error(app, clock):
    calls = []

    @app.step(name="flaky", retry=belaydb.Retry(max_attempts=2, initial_backoff=1.0, max_backoff=1.0))
    async def flaky():
        calls.append(1)
        raise ConnectionError("down")

    @app.workflow()
    async def wf():
        try:
            await flaky()
        except belaydb.StepError as e:
            return [e.step_name, e.error_type, e.message, e.attempts]
        return "no error"

    h = app.start(wf)
    run(app)
    assert h.status() == "pending"
    clock.advance(1)
    run(app)
    assert h.result(timeout=10) == ["flaky", "ConnectionError", "down", 2]
    assert len(calls) == 2


def test_s7_async_workflow_failure(app):
    @app.workflow()
    async def wf():
        raise PermissionError("denied")

    h = app.start(wf)
    run(app)
    with pytest.raises(belaydb.WorkflowFailedError) as info:
        h.result(timeout=10)
    assert (info.value.error_type, info.value.message) == ("PermissionError", "denied")


def test_s7_idempotency_key_inside_async_step(app):
    @app.step()
    async def k1():
        return belaydb.idempotency_key()

    @app.step()
    async def k2():
        return belaydb.idempotency_key()

    @app.workflow()
    async def wf():
        return [await k1(), await k2()]

    h = app.start(wf)
    run(app)
    a, b = h.result(timeout=10)
    assert isinstance(a, str) and isinstance(b, str) and a != b


def test_s7_sync_workflow_calling_async_step_raises_type_error(app):
    @app.step()
    async def astep():
        return 1

    @app.workflow()
    def wf():
        try:
            res = astep()
        except TypeError:
            return "TypeError"
        if inspect.iscoroutine(res):
            res.close()
        return "no error"

    h = app.start(wf)
    run(app)
    assert h.result(timeout=10) == "TypeError"


def test_s7_sleep_in_async_workflow_raises_type_error(app):
    @app.workflow()
    async def wf():
        try:
            belaydb.sleep(1)
        except TypeError:
            return "TypeError"
        return "no error"

    h = app.start(wf)
    run(app)
    assert h.result(timeout=10) == "TypeError"


def test_s7_sleep_async_in_sync_workflow_raises_type_error(app):
    # A sync workflow cannot `await`. Whether the TypeError is raised by the
    # call itself or when the returned awaitable is driven is not specified,
    # so accept either (see decisions/agent-ST-python-spec-tests-m5.md).
    @app.workflow()
    def wf():
        try:
            aw = belaydb.sleep_async(1)
        except TypeError:
            return "TypeError"
        try:
            asyncio.run(_await(aw))
        except TypeError:
            return "TypeError"
        return "no error"

    h = app.start(wf)
    run(app)
    assert h.result(timeout=10) == "TypeError"


async def _await(aw):
    return await aw


def test_s7_async_step_outside_workflow_runs_plainly(app):
    calls = []

    @app.step(timeout=5.0)
    async def astep(x):
        calls.append(x)
        return (x,)

    assert asyncio.run(_await(astep(3))) == (3,)
    assert calls == [3]


def test_s7_sleep_async_outside_workflow_raises():
    async def main():
        await belaydb.sleep_async(1)

    with pytest.raises(belaydb.NotInWorkflowError):
        asyncio.run(main())


def test_s7_sync_and_async_workflows_in_one_worker(app):
    @app.workflow()
    def sync_wf():
        return "sync"

    @app.workflow()
    async def async_wf():
        return "async"

    hs = [app.start(sync_wf) for _ in range(3)]
    ha = [app.start(async_wf) for _ in range(3)]
    run(app)
    assert [h.result(timeout=10) for h in hs] == ["sync"] * 3
    assert [h.result(timeout=10) for h in ha] == ["async"] * 3


def test_s7_async_workflows_run_concurrently_on_one_loop(app):
    # Two async runs that each wait for the other only finish if the worker
    # interleaves them on its event loop.
    state = {"arrived": 0}

    @app.step()
    async def rendezvous():
        state["arrived"] += 1
        for _ in range(1000):
            if state["arrived"] >= 2:
                return "met"
            await asyncio.sleep(0.005)
        return "alone"

    @app.workflow()
    async def wf():
        return await rendezvous()

    h1, h2 = app.start(wf), app.start(wf)
    run(app)
    assert h1.result(timeout=10) == "met" and h2.result(timeout=10) == "met"
