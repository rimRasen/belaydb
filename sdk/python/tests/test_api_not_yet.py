"""A step that says "not yet" (API.md section 21, G18)."""

from __future__ import annotations

import asyncio
import logging
import threading
import time

import pytest

import belaydb
from belaydb import _parking


@pytest.fixture
def clock():
    return belaydb.ManualClock()


@pytest.fixture
def app(tmp_path, clock):
    app = belaydb.App(tmp_path / "n.db", clock=clock)
    yield app
    app.close()


def drain(app):
    app.run_worker(until_idle=True, poll_interval=0.01)


def pass_time(app, clock, seconds, step=1):
    for _ in range(int(seconds / step)):
        clock.advance(step)
        drain(app)


def ready_after(looks, clock, seconds, **options):
    """A step function that says "not yet" until so many seconds have passed."""
    start = clock.now_ms()

    def look():
        looks.append((clock.now_ms() - start) / 1000)
        if looks[-1] < seconds:
            raise belaydb.NotYet(**options)
        return "ready"

    return look


@pytest.mark.parametrize("is_async", [False, True])
def test_g18_the_step_runs_again_at_its_time_and_not_before(app, clock, is_async):
    looks = []
    look = ready_after(looks, clock, 25, after=10)
    if is_async:

        @app.step(name="look")
        async def step():
            return look()

        @app.workflow()
        async def wf():
            return await step()
    else:
        step = app.step(name="look")(look)

        @app.workflow()
        def wf():
            return step()

    h = app.start(wf)
    drain(app)
    pass_time(app, clock, 40)
    assert h.result(timeout=0) == "ready"
    assert looks == [0, 10, 20, 30]
    # One step, however often it looked.
    assert [s.name for s in h.history()] == ["look"]


def test_g18_it_uses_up_no_retries_and_failures_count_in_a_row(app, clock):
    calls = []

    @app.step(retry=belaydb.Retry(2, initial_backoff=0, max_backoff=0))
    def look():
        calls.append(1)
        if len(calls) == 20:
            return "ready"
        if len(calls) % 2:
            raise ConnectionError("no network")
        raise belaydb.NotYet(5)

    @app.workflow()
    def wf():
        return look()

    h = app.start(wf)
    drain(app)
    pass_time(app, clock, 50, step=5)
    assert h.result(timeout=0) == "ready"
    assert len(calls) == 20


def test_g18_two_failures_in_a_row_after_a_not_yet_fail_the_step(app, clock):
    calls = []

    @app.step(retry=belaydb.Retry(2, initial_backoff=0, max_backoff=0))
    def look():
        calls.append(1)
        if len(calls) == 1:
            raise belaydb.NotYet(5)
        raise ConnectionError("no network")

    @app.workflow()
    def wf():
        try:
            look()
        except belaydb.StepError as e:
            return [e.error_type, e.attempts]

    h = app.start(wf)
    drain(app)
    clock.advance(5)
    drain(app)
    assert h.result(timeout=0) == ["ConnectionError", 3]


@pytest.mark.parametrize("is_async", [False, True])
def test_g18_the_timeout_counts_from_the_first_not_yet(app, clock, is_async):
    looks = []
    look = ready_after(looks, clock, 1000, after=10, timeout=25)
    if is_async:

        @app.step(name="look")
        async def step():
            return look()

        @app.workflow()
        async def wf():
            try:
                await step()
            except belaydb.StepError as e:
                await belaydb.sleep_async(1)  # so that this is replayed
                return [e.step_name, e.error_type, e.message, e.attempts]
    else:
        step = app.step(name="look")(look)

        @app.workflow()
        def wf():
            try:
                step()
            except belaydb.StepError as e:
                belaydb.sleep(1)
                return [e.step_name, e.error_type, e.message, e.attempts]

    h = app.start(wf)
    drain(app)
    pass_time(app, clock, 30)
    message = 'the step still said "not yet" after 25 s'
    assert h.result(timeout=0) == ["look", "WaitTimeoutError", message, 4]
    # The last look is due at the end of the time.
    assert looks == [0, 10, 20, 25]


def test_g18_an_answer_after_the_time_still_counts(app, clock):
    looks = []
    look = app.step(name="look")(ready_after(looks, clock, 30, after=10, timeout=20))

    @app.workflow()
    def wf():
        return look()

    h = app.start(wf)
    drain(app)
    clock.advance(3600)  # no worker was running
    drain(app)
    assert h.result(timeout=0) == "ready"


def test_g18_another_branch_is_not_interrupted(app, clock):
    looks, executed = [], []

    @app.step()
    async def look():
        looks.append(1)
        if len(looks) < 4:
            raise belaydb.NotYet(0.05)
        return "ready"

    @app.step()
    async def slow():
        executed.append(1)
        for _ in range(100):
            await asyncio.sleep(0.02)
            clock.advance(0.02)
        return "slow"

    @app.workflow()
    async def wf():
        return await asyncio.gather(look(), slow())

    h = app.start(wf)
    drain(app)
    assert h.result(timeout=0) == ["ready", "slow"]
    assert executed == [1]
    assert len(looks) == 4


def test_g18_a_message_for_another_branch_does_not_bring_the_look_forward(app, clock):
    looks, got = [], []
    look = ready_after(looks, clock, 10, after=10)

    @app.step(name="look")
    async def step():
        return look()

    @app.workflow()
    async def wf():
        async def receive():
            got.append(await belaydb.recv_async())

        out, _ = await asyncio.gather(step(), receive())
        return out

    h = app.start(wf)
    drain(app)
    clock.advance(4)
    h.send("hello")
    drain(app)
    assert got == ["hello"]
    assert looks == [0]
    clock.advance(6)
    drain(app)
    assert looks == [0, 10]
    assert h.result(timeout=0) == "ready"


def test_g18_a_transaction_step_undoes_its_sql(app, clock):
    looks = []
    look = ready_after(looks, clock, 10, after=10)
    with app.transaction() as tx:
        tx.execute("CREATE TABLE seen (n INTEGER)")

    @app.transaction_step()
    def note(tx):
        tx.execute("INSERT INTO seen VALUES (1)")
        return look()

    @app.workflow()
    def wf():
        return note()

    h = app.start(wf)
    drain(app)
    assert app.query("SELECT count(*) FROM seen").fetchone() == (0,)
    clock.advance(10)
    drain(app)
    assert h.result(timeout=0) == "ready"
    assert app.query("SELECT count(*) FROM seen").fetchone() == (1,)


def test_g18_a_step_in_a_branch_waits_too_and_suspends_the_run_at_once(app, clock, monkeypatch):
    monkeypatch.setattr(_parking, "_IDLE_SECONDS", 3600)  # nothing may need it
    looks, start = [], clock.now_ms()

    @app.step()
    async def look():
        looks.append(clock.now_ms() - start)
        if len(looks) < 3:
            raise belaydb.NotYet(1)

    async def branch():
        await look()

    @app.workflow()
    async def flow():
        await asyncio.gather(branch(), belaydb.sleep_async(0.4))

    run = app.start(flow)
    for _ in range(25):
        stop = threading.Event()
        timer = threading.Timer(20, stop.set)
        timer.start()
        app.run_worker(until_idle=True, stop=stop, poll_interval=0.01)
        timer.cancel()
        assert not stop.is_set(), "the run was not suspended"
        clock.advance(0.1)
    assert looks == [0, 1000, 2000]
    assert run.status() == "completed"


def test_the_run_is_suspended_although_a_branch_awaits_something_unknown(app, clock):
    looks, blocked = [], [True]

    @app.step()
    async def look():
        looks.append(1)
        if len(looks) == 1:
            raise belaydb.NotYet(1)

    async def unknown():
        if blocked[0]:
            await asyncio.Event().wait()

    @app.workflow()
    async def flow():
        await asyncio.gather(look(), unknown())

    run = app.start(flow)
    drain(app)  # would not return if the run stayed in memory
    assert len(looks) == 1
    blocked[0] = False
    clock.advance(1)
    drain(app)
    assert run.status() == "completed"


def test_g18_cancelling_ends_the_wait(app, clock):
    looks = []
    look = app.step(name="look")(ready_after(looks, clock, 1000, after=10))

    @app.workflow()
    def wf():
        return look()

    h = app.start(wf)
    drain(app)
    h.cancel()
    clock.advance(100)
    drain(app)
    assert looks == [0]
    assert h.status() == "cancelled"


def test_g18_retrying_the_run_waits_anew(app, clock):
    looks = []
    look = app.step(name="look")(ready_after(looks, clock, 30, after=10, timeout=10))

    @app.workflow()
    def wf():
        return look()

    h = app.start(wf)
    drain(app)
    clock.advance(10)
    drain(app)
    assert h.status() == "failed"
    clock.advance(10)
    h.retry()
    drain(app)
    assert h.status() == "pending"
    clock.advance(10)
    drain(app)
    assert h.result(timeout=0) == "ready"


def test_g4_every_look_has_the_same_idempotency_key(app, clock):
    keys = []

    @app.step()
    def look():
        keys.append(belaydb.idempotency_key())
        if len(keys) < 3:
            raise belaydb.NotYet(1)

    @app.workflow()
    def wf():
        look()

    app.start(wf)
    drain(app)
    pass_time(app, clock, 2)
    assert len(keys) == 3 and len(set(keys)) == 1


def test_a_running_worker_repeats_the_step_without_other_work(tmp_path):
    """Real time, and a delay so short that parking hardly pays."""
    with belaydb.App(tmp_path / "r.db") as app:
        looks = []

        @app.step()
        def look():
            looks.append(1)
            if len(looks) < 10:
                raise belaydb.NotYet(0)

        @app.workflow()
        def wf():
            look()

        h = app.start(wf)
        drain(app)
        assert h.status() == "completed"
        assert len(looks) == 10


@pytest.mark.parametrize("is_async", [False, True])
def test_a_stopped_worker_gives_a_waiting_run_back(app, is_async):
    """`stop` doesn't wait until a step has got its answer."""
    stop = threading.Event()

    def look():
        stop.set()
        raise belaydb.NotYet(0)

    if is_async:

        @app.step()
        async def step():
            look()

        @app.workflow()
        async def wf():
            await step()
    else:
        step = app.step()(look)

        @app.workflow()
        def wf():
            step()

    h = app.start(wf)
    started = time.monotonic()
    app.run_worker(stop=stop, poll_interval=0.01)
    assert time.monotonic() - started < 20
    assert h.status() == "pending"


def test_outside_a_workflow_and_in_another_step(app, clock):
    looks = []
    inner = app.step(name="inner")(ready_after(looks, clock, 10, after=10))
    with pytest.raises(belaydb.NotYet) as caught:
        inner()
    assert (caught.value.after, caught.value.timeout) == (10, None)
    assert str(caught.value) == "not yet; try again in 10 s"

    @app.step(name="outer")
    def outer():
        return inner()

    @app.workflow()
    def wf():
        return outer()

    h = app.start(wf)
    drain(app)
    clock.advance(10)
    drain(app)
    assert h.result(timeout=0) == "ready"
    assert [s.name for s in h.history()] == ["outer"]


@pytest.mark.parametrize("bad", [-1, float("inf"), float("nan")])
def test_bad_values(bad):
    with pytest.raises(ValueError):
        belaydb.NotYet(bad)
    with pytest.raises(ValueError):
        belaydb.NotYet(1, timeout=bad)


@pytest.mark.parametrize("bad", ["1", True])
def test_bad_types(bad):
    with pytest.raises(TypeError):
        belaydb.NotYet(bad)
    with pytest.raises(TypeError):
        belaydb.NotYet(1, timeout=bad)
    with pytest.raises(TypeError):
        belaydb.NotYet(None)


def test_it_is_no_error_in_the_log(app, clock, caplog):
    looks = []
    look = app.step(name="look")(ready_after(looks, clock, 1000, after=10, timeout=20))

    @app.workflow()
    def wf():
        with pytest.raises(belaydb.StepError):
            look()

    with caplog.at_level(logging.DEBUG, logger="belaydb"):
        app.start(wf, workflow_id="w")
        drain(app)
        pass_time(app, clock, 20, step=10)
    steps = [
        (r.levelname, r.belaydb)
        for r in caplog.records
        if getattr(r, "belaydb", {}).get("event", "").startswith("step_")
    ]
    assert [(level, e["event"]) for level, e in steps] == [
        ("DEBUG", "step_not_yet"),
        ("DEBUG", "step_not_yet"),
        ("INFO", "step_failed"),
    ]
    first, last = steps[0][1], steps[-1][1]
    assert (first["step"], first["step_name"], first["workflow_id"]) == ("0", "look", "w")
    assert first["wake_at_ms"] == clock.now_ms() - 10_000
    assert (last["error_type"], last["failures"]) == ("WaitTimeoutError", 3)
