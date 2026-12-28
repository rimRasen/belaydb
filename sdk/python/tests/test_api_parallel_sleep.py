"""Sleeps in parallel branches overlap (API.md section 7, G8)."""

from __future__ import annotations

import asyncio
import threading

import pytest

import belaydb
from belaydb._runtime import RunContext


@pytest.fixture
def clock():
    return belaydb.ManualClock()


@pytest.fixture
def app(tmp_path, clock):
    return belaydb.App(tmp_path / "s.db", clock=clock)


def drain(app):
    app.run_worker(until_idle=True, poll_interval=0.01)


def test_g8_parallel_sleeps_overlap_and_keep_their_own_deadlines(app, clock):
    woke = {}

    @app.workflow()
    async def wf():
        async def one(seconds):
            await belaydb.sleep_async(seconds)
            woke.setdefault(seconds, clock.now_ms() - start)

        await asyncio.gather(one(10), one(30), one(20))
        return "done"

    start = clock.now_ms()
    h = app.start(wf)
    drain(app)
    assert woke == {}
    for _ in range(30):
        assert h.status() == "pending"
        clock.advance(1)
        drain(app)
    assert h.result(timeout=0) == "done"
    assert woke == {10: 10_000, 20: 20_000, 30: 30_000}


def test_sleep_does_not_interrupt_a_step_beside_it(app, clock):
    executed = []

    @app.step()
    async def slow():
        executed.append(1)
        await asyncio.sleep(1.3)  # longer than _IDLE_SECONDS in _parking.py
        return "slow"

    @app.workflow()
    async def wf():
        _, out = await asyncio.gather(belaydb.sleep_async(5), slow())
        return out

    h = app.start(wf)
    drain(app)
    clock.advance(5)
    drain(app)
    assert h.result(timeout=0) == "slow"
    assert executed == [1]


def test_sleep_beside_a_wait(app, clock):
    @app.workflow()
    async def wf():
        async def nap():
            await belaydb.sleep_async(10)
            return "slept"

        return await asyncio.gather(nap(), belaydb.recv_async())

    h = app.start(wf)
    drain(app)
    h.send("m")
    drain(app)
    assert h.status() == "pending"  # the message is taken, the sleep goes on
    assert [s.name for s in h.history()] == ["recv:default"]
    clock.advance(10)
    drain(app)
    assert h.result(timeout=0) == ["slept", "m"]


def test_g8_deadline_survives_another_suspension(app, clock, monkeypatch):
    """A retry in another branch suspends the run; the sleep's end stays."""
    failures, stored, call = [1], threading.Event(), RunContext.call

    def watched(ctx, method, *args):
        found = call(ctx, method, *args)
        if method == "begin_sleep":
            stored.set()
        return found

    monkeypatch.setattr(RunContext, "call", watched)

    @app.step(retry=belaydb.Retry(3, initial_backoff=4, max_backoff=4))
    async def flaky():
        # Not before the other branch has stored its sleep: it starts then.
        while not stored.is_set():
            await asyncio.sleep(0.001)
        if failures:
            failures.pop()
            raise ConnectionError
        return "ok"

    @app.workflow()
    async def wf():
        return await asyncio.gather(belaydb.sleep_async(10), flaky())

    h = app.start(wf)
    drain(app)
    clock.advance(4)
    drain(app)
    clock.advance(5.5)
    drain(app)
    assert h.status() == "pending"
    clock.advance(0.5)
    drain(app)
    assert h.result(timeout=0) == [None, "ok"]


def test_branch_blocked_by_a_semaphore_does_not_hold_the_worker(app, clock):
    """belaydb can't see what the second branch waits for. The sleep must
    suspend the run anyway, or `run_worker` would never return here."""

    @app.workflow()
    async def wf():
        one_at_a_time = asyncio.Semaphore(1)

        async def one(n):
            async with one_at_a_time:
                await belaydb.sleep_async(10)
            return n

        return await asyncio.gather(one(1), one(2))

    h = app.start(wf)
    for _ in range(2):
        drain(app)
        assert h.status() == "pending"
        clock.advance(10)
    drain(app)
    assert h.result(timeout=0) == [1, 2]


def test_retrying_a_failed_run_starts_the_unfinished_sleep_again(app, clock):
    broken = [True]

    @app.step()
    async def pay():
        if broken:
            raise ValueError("no")
        return "paid"

    @app.workflow()
    async def wf():
        return await asyncio.gather(belaydb.sleep_async(10), pay())

    h = app.start(wf)
    drain(app)
    assert h.status() == "failed"
    broken.clear()
    clock.advance(7)
    h.retry()
    drain(app)
    clock.advance(9)
    drain(app)
    assert h.status() == "pending"
    clock.advance(1)
    drain(app)
    assert h.result(timeout=0) == [None, "paid"]
