"""A run must not be parked while one of its tasks is about to go on.

Between the end of a branch and the moment its parent runs again, asyncio needs
some rounds of its loop. In them every task looks as if it waited. Here the
waiting branch looks in every round, so it always meets that moment."""

from __future__ import annotations

import asyncio
import time

import pytest

import belaydb
from belaydb import _parking, _worker


@pytest.fixture
def app(tmp_path, monkeypatch):
    monkeypatch.setattr(_parking, "_LOOK_SECONDS", 0)
    return belaydb.App(tmp_path / "p.db", clock=belaydb.ManualClock())


def drain(app):
    app.run_worker(until_idle=True, poll_interval=0.01)


def begin(app, wait):
    @app.step()
    async def look():
        raise belaydb.NotYet(10)

    return {
        "sleep": lambda: belaydb.sleep_async(10),
        "message": belaydb.recv_async,
        "not yet": look,
    }[wait]()


async def through_gather(waiting, step):
    return await asyncio.gather(waiting, step)


async def through_nested_gathers(waiting, step):
    for _ in range(5):
        step = asyncio.gather(step)
    return await asyncio.gather(waiting, step)


async def through_task_group(waiting, step):
    async with asyncio.TaskGroup() as group:
        group.create_task(waiting)
        group.create_task(step)


async def through_wait(waiting, step):
    tasks = [asyncio.ensure_future(waiting), asyncio.ensure_future(step)]
    done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    return [t.result() for t in done]


async def through_nested_tasks(waiting, step):
    async def inner(coro, depth):
        return await (asyncio.create_task(inner(coro, depth - 1)) if depth else coro)

    return await asyncio.gather(waiting, inner(step, 5))


SHAPES = [
    through_gather,
    through_nested_gathers,
    through_task_group,
    through_wait,
    through_nested_tasks,
]


@pytest.mark.parametrize("wait", ["sleep", "message", "not yet"])
@pytest.mark.parametrize("shape", SHAPES)
def test_a_failed_branch_ends_the_run_at_once(app, shape, wait):
    @app.step()
    async def pay():
        raise ValueError("no")

    @app.workflow()
    async def wf():
        waiting = begin(app, wait)
        await shape(waiting, pay())

    runs = [app.start(wf) for _ in range(5)]
    drain(app)
    assert [h.status() for h in runs] == ["failed"] * 5


@pytest.mark.parametrize("wait", ["sleep", "message", "not yet"])
def test_the_first_finished_branch_lets_the_run_go_on(app, wait):
    shipped = []

    @app.step()
    async def pay():
        return "paid"

    @app.step()
    async def ship(what):
        shipped.append(what)

    @app.workflow()
    async def wf():
        waiting = begin(app, wait)
        await ship(*await through_wait(waiting, pay()))

    runs = [app.start(wf) for _ in range(5)]
    drain(app)
    assert shipped == ["paid"] * 5
    assert [h.status() for h in runs] == ["completed"] * 5


@pytest.mark.parametrize("wait", ["sleep", "message", "not yet"])
@pytest.mark.parametrize("fails", [False, True])
def test_a_branch_left_behind_does_not_suspend_a_finished_run(app, monkeypatch, wait, fails):
    finish = _worker.Worker._finish

    def slow(*args):
        time.sleep(0.2)  # a slow disk
        finish(*args)

    monkeypatch.setattr(_worker.Worker, "_finish", slow)

    @app.step()
    async def pause():
        await asyncio.sleep(0.05)

    @app.workflow()
    async def wf():
        waiting = begin(app, wait)
        left = asyncio.create_task(waiting)
        await pause()
        assert not left.done()
        if fails:
            raise ValueError("no")
        return "done"

    h = app.start(wf)
    drain(app)
    assert h.status() == ("failed" if fails else "completed")
