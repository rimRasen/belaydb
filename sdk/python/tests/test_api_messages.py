"""Messages (API.md section 12, G9)."""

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
    return belaydb.App(tmp_path / "m.db", clock=clock)


def drain(app):
    app.run_worker(until_idle=True, poll_interval=0.01)


def is_waiting(app, workflow_id):
    # A run nobody executes: pending. (`until_idle` returned, so it is parked.)
    return app.handle(workflow_id).status() == "pending"


def both_kinds(app, topic="default", timeout=None):
    @app.workflow(name="sync")
    def sync_wf():
        return belaydb.recv(topic, timeout=timeout)

    @app.workflow(name="async")
    async def async_wf():
        return await belaydb.recv_async(topic, timeout=timeout)

    return {"sync": sync_wf, "async": async_wf}


@pytest.mark.parametrize("kind", ["sync", "async"])
def test_message_sent_before_or_while_waiting(app, kind):
    wf = both_kinds(app)[kind]
    early = app.start(wf, workflow_id="early")
    assert early.send({"n": [1, None]}) is True
    late = app.start(wf, workflow_id="late")
    drain(app)
    assert early.result(timeout=0) == {"n": [1, None]}
    assert is_waiting(app, "late")
    assert app.send("late", "hello") is True
    drain(app)
    assert late.result(timeout=0) == "hello"


@pytest.mark.parametrize("kind", ["sync", "async"])
def test_timeout_raises_and_counts_from_the_first_call(app, clock, kind):
    wf = both_kinds(app, timeout=10)[kind]
    h = app.start(wf)
    drain(app)
    clock.advance(9.5)
    drain(app)
    assert is_waiting(app, h.workflow_id)
    clock.advance(0.5)
    drain(app)
    with pytest.raises(belaydb.WorkflowFailedError) as e:
        h.result(timeout=0)
    assert e.value.error_type == "WaitTimeoutError"
    assert issubclass(belaydb.WaitTimeoutError, TimeoutError)
    assert h.history()[0].value["type"] == "WaitTimeoutError"


@pytest.mark.parametrize("kind", ["sync", "async"])
def test_zero_timeout_only_looks(app, kind):
    h = app.start(both_kinds(app, timeout=0)[kind])
    drain(app)
    assert h.status() == "failed"


def test_order_topics_and_replay(app, clock):
    taken = []

    @app.workflow()
    def wf():
        got = [belaydb.recv("a"), belaydb.recv("b"), belaydb.recv("a")]
        taken.append(got)
        belaydb.sleep(1)  # everything above is replayed after this
        return got

    h = app.start(wf)
    for topic, value in [("a", 1), ("a", 2), ("b", 3), ("a", 4)]:
        h.send(value, topic=topic)
    drain(app)
    clock.advance(1)
    drain(app)
    assert taken == [[1, 3, 2], [1, 3, 2]]
    assert h.result(timeout=0) == [1, 3, 2]
    assert [s.name for s in h.history()][:3] == ["recv:a", "recv:b", "recv:a"]


def test_g9_idempotency_key(app):
    wf = both_kinds(app)["sync"]
    h = app.start(wf)
    assert h.send(1, idempotency_key="k") is True
    assert h.send(2, idempotency_key="k") is False
    drain(app)
    assert h.result(timeout=0) == 1


def test_send_to_unknown_or_finished(app):
    wf = both_kinds(app)["sync"]
    with pytest.raises(belaydb.NotFoundError):
        app.send("nobody", 1)
    h = app.start(wf)
    h.send(1)
    drain(app)
    with pytest.raises(belaydb.AlreadyFinishedError):
        h.send(2)


def test_send_between_workflows(app, clock):
    @app.workflow()
    def asker(to):
        first = belaydb.send(to, {"from": belaydb.current_workflow_id()}, idempotency_key="q")
        again = belaydb.send(to, "ignored", idempotency_key="q")
        return [first, again, belaydb.recv("answer")]

    @app.workflow()
    async def answerer():
        q = await belaydb.recv_async()
        await belaydb.sleep_async(5)
        return await belaydb.send_async(q["from"], 42, topic="answer")

    b = app.start(answerer, workflow_id="b")
    a = app.start(asker, "b", workflow_id="a")
    drain(app)
    assert is_waiting(app, "a")
    clock.advance(5)
    drain(app)
    assert a.result(timeout=0) == [True, False, 42]
    assert b.result(timeout=0) is True


def test_undeliverable_is_recorded(app, clock):
    calls = []

    @app.workflow()
    def late():
        return 1

    @app.workflow()
    def wf():
        try:
            belaydb.send("later", 1)
        except belaydb.NotFoundError as e:
            calls.append(str(e))
        belaydb.sleep(1)
        return "done"

    h = app.start(wf)
    drain(app)
    app.start(late, workflow_id="later")
    clock.advance(1)
    drain(app)
    # The replay raises it again, although the run exists by now.
    assert h.result(timeout=0) == "done"
    assert len(calls) == 2 and calls[0] == calls[1]


def test_where_the_functions_may_be_called(app):
    errors = []

    def note(exc, fn, *args):
        with pytest.raises(exc) as e:
            fn(*args)
        errors.append(str(e.value))

    @app.step()
    def step():
        note(belaydb.NotInWorkflowError, belaydb.recv)
        note(belaydb.NotInWorkflowError, belaydb.send, "x", 1)
        return [belaydb.current_workflow_id(), app.send("other", "from a step")]

    @app.workflow()
    def other():
        return belaydb.recv()

    @app.workflow()
    def wf():
        note(RuntimeError, app.send, "other", 1)
        note(TypeError, lambda: asyncio.run(belaydb.recv_async()))
        return step()

    @app.workflow()
    async def async_wf():
        note(TypeError, belaydb.recv)
        note(TypeError, belaydb.send, "other", 1)

    note(belaydb.NotInWorkflowError, belaydb.recv)
    note(belaydb.NotInWorkflowError, belaydb.current_workflow_id)
    o = app.start(other, workflow_id="other")
    h = app.start(wf, workflow_id="w")
    a = app.start(async_wf)
    drain(app)
    assert h.result(timeout=0) == ["w", True]
    assert a.result(timeout=0) is None
    assert o.result(timeout=0) == "from a step"
    assert len(errors) == 8


def test_changed_topic_is_a_divergence(app, clock):
    topic = ["a"]

    @app.workflow()
    def wf():
        belaydb.recv(topic[0])
        belaydb.sleep(1)

    h = app.start(wf)
    h.send(1, topic="a")
    drain(app)
    topic[0] = "b"
    clock.advance(1)
    drain(app)
    assert h.status() != "completed"


@pytest.mark.parametrize("kind", ["sync", "async"])
def test_bad_arguments(app, kind):
    h = app.start(both_kinds(app)[kind])
    with pytest.raises(TypeError):
        h.send(object())
    with pytest.raises(TypeError):
        h.send(1, topic=3)
    with pytest.raises(TypeError):
        app.send(3, 1)


# ---------------------------------------------------------------- branches


def test_waiting_run_uses_no_slot(app):
    wf = both_kinds(app)

    @app.workflow()
    def quick():
        return "ran"

    for i in range(3):
        app.start(wf["sync"], workflow_id=f"s{i}")
        app.start(wf["async"], workflow_id=f"a{i}")
    q = app.start(quick)
    app.run_worker(until_idle=True, poll_interval=0.01, concurrency=1)
    assert q.result(timeout=0) == "ran"


def test_branches_wait_together(app):
    runs = []

    @app.workflow()
    async def wf():
        runs.append(1)
        return await asyncio.gather(belaydb.recv_async("a"), belaydb.recv_async("b"))

    h = app.start(wf)
    drain(app)
    assert is_waiting(app, h.workflow_id)
    h.send("B", topic="b")
    drain(app)
    assert is_waiting(app, h.workflow_id)
    h.send("A", topic="a")
    drain(app)
    assert h.result(timeout=0) == ["A", "B"]
    assert len(runs) == 3  # suspended twice


def test_other_branch_keeps_the_run_alive(app):
    """A busy branch must be able to send the very request that is answered."""
    executed = []

    @app.step()
    async def slow():
        executed.append(1)
        await asyncio.sleep(0.2)
        return "slow"

    @app.workflow()
    async def wf():
        async def work():
            out = await slow()
            await belaydb.send_async(belaydb.current_workflow_id(), out)
            return "sent"

        return await asyncio.gather(belaydb.recv_async(), work())

    h = app.start(wf)
    drain(app)
    assert h.result(timeout=0) == ["slow", "sent"]
    assert executed == [1]


def test_waiting_branch_beside_plain_asyncio_sleep(app):
    @app.workflow()
    async def wf():
        async def work():
            await asyncio.sleep(0.2)
            return "slept"

        return await asyncio.gather(belaydb.recv_async(timeout=100), work())

    h = app.start(wf)
    done = threading.Timer(0.05, lambda: h.send("m"))
    done.start()
    drain(app)
    done.join()
    drain(app)
    assert h.result(timeout=0) == ["m", "slept"]


def test_main_sleeps_while_a_task_waits(app, clock):
    @app.workflow()
    async def wf():
        task = asyncio.create_task(belaydb.recv_async())
        await belaydb.sleep_async(10)
        return await task

    h = app.start(wf)
    drain(app)
    h.send("m")
    drain(app)
    assert is_waiting(app, h.workflow_id)  # a message does not end a sleep
    clock.advance(10)
    drain(app)
    assert h.result(timeout=0) == "m"


def test_nested_tasks_are_parked(app):
    @app.workflow()
    async def wf():
        async def inner(topic):
            async with asyncio.timeout(None):
                return await asyncio.gather(belaydb.recv_async(topic), belaydb.recv_async(topic))

        return await asyncio.gather(inner("a"), inner("b"))

    h = app.start(wf)
    drain(app)
    for topic in "abab":
        h.send(topic, topic=topic)
    drain(app)
    assert h.result(timeout=0) == [["a", "a"], ["b", "b"]]


def test_worker_stops_while_a_branch_waits(app):
    """The run is given back, not kept until its lease expires."""
    started = threading.Event()

    @app.workflow()
    async def wf():
        async def work():
            started.set()
            await asyncio.sleep(30)

        await asyncio.gather(belaydb.recv_async(), work())

    h = app.start(wf)
    stop = threading.Event()
    t = threading.Thread(target=app.run_worker, kwargs={"stop": stop, "poll_interval": 0.01})
    t.start()
    assert started.wait(5)
    time.sleep(0.05)
    stop.set()
    t.join(5)
    assert not t.is_alive()
    assert h.status() == "pending"


class Hooked:
    """The engine with something happening right before one of its calls."""

    def __init__(self, engine, method, before):
        self._engine, self._method, self._before = engine, method, before

    def __getattr__(self, name):
        real = getattr(self._engine, name)
        if name != self._method:
            return real

        def call(*args, **kwargs):
            self._before(*args)
            return real(*args, **kwargs)

        return call


def test_message_for_another_branch_while_parking(app):
    """Parking looks at every waiting branch, not only at the one that parks."""
    seen = []

    @app.workflow()
    async def wf():
        async def one(topic):
            seen.append(await belaydb.recv_async(topic))

        await asyncio.gather(one("a"), one("b"), one("c"))

    h = app.start(wf)
    engine, sent = app._engine, []

    def send_once(_lease, steps):
        if not sent:
            assert sorted(steps) == [("0", 0), ("1", 0), ("2", 0)]
            sent.extend(engine.send(h.workflow_id, t, b'"%s"' % t.encode(), "json") for t in "bc")

    app._engine_obj = Hooked(engine, "park", send_once)
    drain(app)
    assert sent == [True, True]
    assert is_waiting(app, h.workflow_id)
    assert sorted(seen) == ["b", "c"]


def test_step_beside_a_waiting_task_is_not_interrupted(app):
    executed = []

    @app.step()
    async def slow():
        executed.append(1)
        await asyncio.sleep(0.1)
        return "done"

    @app.workflow()
    async def wf():
        task = asyncio.create_task(belaydb.recv_async())
        out = await slow()
        await belaydb.send_async(belaydb.current_workflow_id(), out)
        return await task

    h = app.start(wf)
    drain(app)
    assert h.result(timeout=0) == "done"
    assert executed == [1]


def test_sleep_beside_a_waiting_task_is_recorded(app, clock):
    """Were the run parked while the sleep is being recorded, nothing would
    ever wake it."""

    @app.workflow()
    async def wf():
        task = asyncio.create_task(belaydb.recv_async())
        await belaydb.sleep_async(10)
        await belaydb.send_async(belaydb.current_workflow_id(), "after the sleep")
        return await task

    app._engine_obj = Hooked(app._engine, "begin_sleep", lambda *_: time.sleep(0.1))
    h = app.start(wf)
    drain(app)
    clock.advance(10)
    drain(app)
    assert h.result(timeout=0) == "after the sleep"


def test_two_waits_of_one_task_and_its_child(app):
    """The main line is still asking for its message when its task parks."""

    @app.workflow()
    async def wf():
        task = asyncio.create_task(belaydb.recv_async("a"))
        await asyncio.sleep(0)
        got = await belaydb.recv_async("b")
        await belaydb.send_async(belaydb.current_workflow_id(), "A", topic="a")
        return [got, await task]

    def slow_b(_lease, _index, _name, topic, *_):
        if topic == "b":
            time.sleep(0.1)

    app._engine_obj = Hooked(app._engine, "recv", slow_b)
    h = app.start(wf)
    drain(app)
    h.send("B", topic="b")
    drain(app)
    assert h.result(timeout=0) == ["B", "A"]
