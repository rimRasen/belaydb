"""SDK unit tests: workers, leases, async workflows (API.md sections 6, 7)."""

from __future__ import annotations

import asyncio
import threading
import time

import pytest

import belaydb
from belaydb import _native


@pytest.fixture
def clock():
    return belaydb.ManualClock()


def drain(app):
    app.run_worker(until_idle=True, poll_interval=0.01)


def run_in_thread(app, **kwargs):
    stop = threading.Event()
    t = threading.Thread(target=app.run_worker, kwargs=dict(stop=stop, **kwargs), daemon=True)
    t.start()
    return stop, t


def wait_for(cond, timeout=5.0):
    end = time.monotonic() + timeout
    while not cond():
        if time.monotonic() > end:
            raise AssertionError("condition not met in time")
        time.sleep(0.005)


# ---------------------------------------------------------------- workers


def test_until_idle_returns_with_future_deadlines(tmp_path, clock):
    app = belaydb.App(tmp_path / "w.db", clock=clock)

    @app.workflow()
    def wf(n):
        belaydb.sleep(n)
        return n

    hs = [app.start(wf, n) for n in (1, 2, 3)]
    t0 = time.monotonic()
    drain(app)
    assert time.monotonic() - t0 < 2.0  # did not wait for engine deadlines
    assert [h.status() for h in hs] == ["pending"] * 3
    clock.advance(2)
    drain(app)
    assert [h.status() for h in hs] == ["completed", "completed", "pending"]
    clock.advance(1)
    drain(app)
    assert hs[2].result() == 3


def test_concurrency_limits_parallel_runs(tmp_path, clock):
    app = belaydb.App(tmp_path / "c.db", clock=clock)
    lock = threading.Lock()
    active = {"now": 0, "max": 0}

    @app.step()
    def work():
        with lock:
            active["now"] += 1
            active["max"] = max(active["max"], active["now"])
        time.sleep(0.05)
        with lock:
            active["now"] -= 1

    @app.workflow()
    def wf():
        work()

    hs = [app.start(wf) for _ in range(6)]
    app.run_worker(until_idle=True, concurrency=2, poll_interval=0.01)
    assert all(h.status() == "completed" for h in hs)
    assert active["max"] == 2


def test_stop_event_returns_and_worker_runs_in_background(tmp_path):
    app = belaydb.App(tmp_path / "s.db")

    @app.workflow()
    def wf(x):
        return x + 1

    stop, t = run_in_thread(app, poll_interval=0.05)
    h = app.start(wf, 41)
    assert h.result(timeout=5) == 42
    stop.set()
    t.join(timeout=5)
    assert not t.is_alive()


def test_stop_lets_running_step_record_then_hands_run_back(tmp_path, clock):
    app = belaydb.App(tmp_path / "st.db", clock=clock)
    started, release = threading.Event(), threading.Event()
    calls = {"second": 0}

    @app.step()
    def first():
        started.set()
        release.wait(5)
        return 1

    @app.step()
    def second():
        calls["second"] += 1
        return 2

    @app.workflow()
    def wf():
        return first() + second()

    h = app.start(wf)
    stop, t = run_in_thread(app, poll_interval=0.01)
    assert started.wait(5)
    stop.set()
    release.set()
    t.join(timeout=5)
    assert not t.is_alive()
    # `first` finished and was recorded; `second` was not started.
    assert [r.name for r in h.history()] == [first.__qualname__]
    assert calls["second"] == 0 and h.status() == "pending"
    # The lease was given back: another worker picks the run up at once.
    drain(app)
    assert h.result() == 3


def test_lease_lost_mid_step_means_no_writes(tmp_path, clock):
    app = belaydb.App(tmp_path / "l.db", clock=clock)
    started, release = threading.Event(), threading.Event()

    @app.step()
    def slow():
        started.set()
        release.wait(5)
        return "late"

    @app.workflow()
    def wf():
        slow()
        return "done"

    h = app.start(wf)
    stop, t = run_in_thread(app, poll_interval=0.01, concurrency=1)
    assert started.wait(5)
    # The lease expires (engine time) and another worker claims the run.
    clock.advance(31)
    other = _native.Engine(str(tmp_path / "l.db"), clock=clock)
    [lease] = other.claim("other-worker", 1)
    release.set()
    stop.set()
    t.join(timeout=5)
    assert h.history() == []
    assert h.status() == "pending"
    # The new owner is unaffected.
    other.record_step(lease, 0, slow.__qualname__, "ok", b'"mine"', "json")
    other.complete(lease, "ok", b'"theirs"', "json")
    assert h.result() == "theirs"


def test_renewal_keeps_lease_then_detects_loss(tmp_path, clock):
    # Short lease so the renewal thread runs every 0.1 s of real time.
    app = belaydb.App(tmp_path / "r.db", clock=clock, lease_seconds=0.3)
    started, release = threading.Event(), threading.Event()
    calls = {"n": 0}

    @app.step()
    def slow():
        calls["n"] += 1
        started.set()
        release.wait(5)
        return 1

    @app.workflow()
    def wf():
        slow()
        return "done"

    h = app.start(wf)
    stop, t = run_in_thread(app, poll_interval=0.01)
    assert started.wait(5)
    # Engine time moves 1 s in total, well past the 0.3 s lease, but in small
    # increments: renewals keep the lease alive.
    # Wait for each renewal instead of sleeping for "long enough": a busy
    # machine can take longer than that, and then the lease really is lost.
    def renewed():
        run = app._engine.get(h.workflow_id)
        return run["lease_expires_at_ms"] == clock.now_ms() + 300

    for _ in range(5):
        clock.advance(0.2)
        deadline = time.monotonic() + 10
        while not renewed() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert app._engine.get(h.workflow_id)["lease_expires_at_ms"] > clock.now_ms()
    # Stop claiming (so the worker cannot re-claim the run), then let the
    # lease expire: the renewal thread finds it lost and the run is abandoned.
    stop.set()
    clock.advance(1)
    time.sleep(0.3)
    release.set()
    t.join(timeout=5)
    assert not t.is_alive()
    assert h.history() == [] and h.status() == "pending"
    assert calls["n"] == 1


def test_cancel_stops_running_workflow(tmp_path, clock):
    app = belaydb.App(tmp_path / "x.db", clock=clock)
    started, release = threading.Event(), threading.Event()

    @app.step()
    def slow():
        started.set()
        release.wait(5)
        return 1

    @app.workflow()
    def wf():
        slow()
        return "done"

    h = app.start(wf)
    stop, t = run_in_thread(app, poll_interval=0.01)
    assert started.wait(5)
    h.cancel()
    release.set()
    stop.set()
    t.join(timeout=5)
    assert h.status() == "cancelled"
    assert h.history() == []
    with pytest.raises(belaydb.WorkflowCancelledError):
        h.result()


def test_unknown_workflow_is_released_and_skipped(tmp_path, clock, caplog):
    app = belaydb.App(tmp_path / "u.db", clock=clock)
    other = belaydb.App(tmp_path / "u.db", clock=clock)

    @other.workflow(name="elsewhere")
    def foreign():
        return 1

    @app.workflow()
    def mine():
        return 2

    hf = [other.start(foreign) for _ in range(3)]
    hm = app.start(mine)
    with caplog.at_level("WARNING", logger="belaydb"):
        app.run_worker(until_idle=True, poll_interval=0.01, concurrency=1)
        app.run_worker(until_idle=True, poll_interval=0.01, concurrency=1)
    # Older foreign runs did not starve ours.
    assert hm.result(timeout=5) == 2
    assert all(h.status() == "pending" for h in hf)
    # Released at once: no waiting for lease expiry.
    assert all(app._engine.get(h.workflow_id)["lease_owner"] is None for h in hf)
    assert caplog.text.count("'elsewhere'") == 1  # once per name
    drain(other)
    assert [h.result() for h in hf] == [1, 1, 1]


def test_exceptions_never_kill_the_worker(tmp_path, clock):
    app = belaydb.App(tmp_path / "e.db", clock=clock)

    @app.workflow()
    def bad():
        raise ZeroDivisionError("x")

    @app.workflow()
    def good():
        return "ok"

    hb, hg = app.start(bad), app.start(good)
    drain(app)
    assert hb.status() == "failed" and hg.result() == "ok"


# ------------------------------------------------------------------ async


def test_async_workflow_with_async_and_sync_steps(tmp_path, clock):
    app = belaydb.App(tmp_path / "a.db", clock=clock)
    calls = {"a": 0, "s": 0}

    @app.step()
    async def fetch(x):
        calls["a"] += 1
        await asyncio.sleep(0)
        return (x, belaydb.idempotency_key())

    @app.step()
    def plain(x):
        calls["s"] += 1
        return x * 10

    @app.workflow()
    async def wf(x):
        a = await fetch(x)
        await belaydb.sleep_async(2)
        b, c = await asyncio.gather(fetch(x + 1), fetch(x + 2))
        return [a[0], b[0], c[0], plain(x)]

    h = app.start(wf, 1, workflow_id="aw")
    drain(app)
    assert h.status() == "pending" and calls == {"a": 1, "s": 0}
    clock.advance(2)
    drain(app)
    assert h.result() == [1, 2, 3, 10]
    assert calls == {"a": 3, "s": 1}
    assert [r.index for r in h.history()] == [0, 1, 2, 3, 4]
    assert h.history()[0].value == [1, _native.step_idempotency_key("aw", 0)]


def test_async_step_timeout_counts_as_failure(tmp_path, clock):
    app = belaydb.App(tmp_path / "t.db", clock=clock)
    calls = {"n": 0}

    @app.step(timeout=0.05, retry=belaydb.Retry(max_attempts=2, initial_backoff=1, max_backoff=1))
    async def hang():
        calls["n"] += 1
        await asyncio.sleep(10)

    @app.workflow()
    async def wf():
        try:
            await hang()
        except belaydb.StepError as e:
            return [e.error_type, e.attempts]

    h = app.start(wf)
    drain(app)
    assert calls["n"] == 1 and h.status() == "pending"
    clock.advance(1)
    drain(app)
    assert h.result() == ["TimeoutError", 2]


def test_async_misuse_is_type_error(tmp_path, clock):
    app = belaydb.App(tmp_path / "m.db", clock=clock)

    @app.step()
    async def astep():
        return 1

    @app.workflow()
    def sync_wf():
        try:
            astep()
        except TypeError:
            return "async step from sync workflow"

    @app.workflow()
    async def async_wf():
        try:
            belaydb.sleep(1)
        except TypeError:
            return "sync sleep in async workflow"

    h1, h2 = app.start(sync_wf), app.start(async_wf)
    drain(app)
    assert h1.result() == "async step from sync workflow"
    assert h2.result() == "sync sleep in async workflow"
    # Outside a workflow an async step is the plain coroutine function.
    assert asyncio.run(astep()) == 1


def test_async_suspension_inside_taskgroup(tmp_path, clock):
    app = belaydb.App(tmp_path / "g.db", clock=clock)
    calls = {"n": 0}

    @app.step(retry=belaydb.Retry(max_attempts=2, initial_backoff=1, max_backoff=1))
    async def flaky():
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("first")
        return "ok"

    @app.step()
    async def fine():
        return "fine"

    @app.workflow()
    async def wf():
        try:
            async with asyncio.TaskGroup() as tg:
                t1 = tg.create_task(flaky())
                t2 = tg.create_task(fine())
        except Exception:
            return "swallowed"
        return [t1.result(), t2.result()]

    h = app.start(wf)
    drain(app)
    assert h.status() == "pending"
    clock.advance(1)
    drain(app)
    assert h.result() == ["ok", "fine"]


# ------------------------------------------- lease lost to the same worker


def test_g6_run_reclaimed_by_same_worker_keeps_its_lease_renewed(tmp_path):
    """Regression (D100): a worker can re-claim a run whose old execution is
    still inside a step (its lease expired, e.g. after a laptop resumed). When
    the old execution ended, it used to unregister the new one, whose lease
    was then never renewed, so a step longer than the lease ran forever."""
    clock = belaydb.ManualClock()
    app = belaydb.App(tmp_path / "o.db", lease_seconds=0.6, clock=clock)
    starts = []
    gates = [threading.Event(), threading.Event()]

    @app.step()
    def long():
        n = len(starts)
        starts.append(n)
        gates[min(n, 1)].wait(20)
        return n

    @app.workflow()
    def wf():
        return long()

    h = app.start(wf)
    stop, t = run_in_thread(app, poll_interval=0.01)
    wait_for(lambda: len(starts) == 1)
    clock.advance(3600)  # the lease expires under the running step
    wait_for(lambda: len(starts) == 2)  # same worker, second execution
    gates[0].set()  # the old execution ends
    # Real time passes and engine time follows: only renewal keeps the lease.
    for _ in range(40):
        time.sleep(0.05)
        clock.advance(0.05)
    assert len(starts) == 2, "the live execution lost its lease"
    gates[1].set()
    assert h.result(timeout=5) == 1
    stop.set()
    t.join(timeout=5)


# -------------------------------------------------- parallel async branches


def _branchy(app, spawn, *, same_names):
    """Two branches of two steps each; the first branch's first step is the
    slower one, so second steps finish in the opposite order of creation."""
    first_results = []

    @app.step(name="fetch")
    async def fetch(x):
        await asyncio.sleep(0.05 if x == "A" else 0)
        return x

    @app.step(name="summarize")
    async def summarize(x):
        return f"summary-{x}"

    @app.step(name="translate")
    async def translate(x):
        return f"translation-{x}"

    async def branch(x):
        v = await fetch(x)
        return await (summarize if same_names or x == "A" else translate)(v)

    @app.workflow(name="wf")
    async def wf():
        r = await spawn(branch)
        first_results.append(r)
        await belaydb.sleep_async(60)
        return r

    return wf, first_results


async def _gather(branch):
    return await asyncio.gather(branch("A"), branch("B"))


async def _task_group(branch):
    async with asyncio.TaskGroup() as tg:
        tasks = [tg.create_task(branch(x)) for x in "AB"]
    return [t.result() for t in tasks]


async def _nested(branch):
    async def outer(x):
        return (await asyncio.gather(branch(x), branch(x + x)))[0]

    return await asyncio.gather(outer("A"), outer("B"))


async def _own_context(branch):
    # Both tasks are given the same context object explicitly.
    import contextvars

    ctx = contextvars.copy_context()
    loop = asyncio.get_running_loop()
    return await asyncio.gather(*(loop.create_task(branch(x), context=ctx) for x in "AB"))


@pytest.mark.parametrize("same_names", [True, False])
@pytest.mark.parametrize("spawn", [_gather, _task_group, _nested, _own_context])
def test_g3_g10_parallel_branches_replay_their_own_results(tmp_path, clock, spawn, same_names):
    """Regression (D101): positions of steps in parallel branches used to
    depend on which branch was faster, so a replay could return one branch's
    result to another, or report a divergence for correct code."""
    app = belaydb.App(tmp_path / "b.db", clock=clock)
    wf, first = _branchy(app, spawn, same_names=same_names)
    handles = [app.start(wf) for _ in range(8)]
    drain(app)
    clock.advance(61)
    drain(app)
    want = ["summary-A", "summary-B" if same_names else "translation-B"]
    assert first == [want] * 16  # 8 first runs and 8 replays
    assert [h.result(timeout=5) for h in handles] == [want] * 8


def test_g4_parallel_branches_have_distinct_stable_keys(tmp_path, clock):
    app = belaydb.App(tmp_path / "k.db", clock=clock)
    seen = {}

    @app.step(name="s", retry=belaydb.Retry(max_attempts=3, initial_backoff=1, max_backoff=1))
    async def s(x, n):
        seen.setdefault((x, n), set()).add(belaydb.idempotency_key())
        if (x, n) == ("B", 1) and len(seen) and not s.failed:
            s.failed = True
            raise RuntimeError("once")
        return n

    s.failed = False

    async def branch(x):
        await s(x, 0)
        return await s(x, 1)

    @app.workflow(name="wf")
    async def wf():
        await s("root", 0)
        return await asyncio.gather(branch("A"), branch("B"))

    h = app.start(wf, workflow_id="keys")
    for _ in range(4):
        drain(app)
        clock.advance(5)
    assert h.result(timeout=5) == [1, 1]
    assert all(len(keys) == 1 for keys in seen.values())  # stable across retries
    assert len(set.union(*seen.values())) == 5  # distinct per step
    assert [(r.branch, r.index) for r in h.history()] == [
        ("", 0), ("0", 0), ("0", 1), ("1", 0), ("1", 1),
    ]


def test_sync_steps_in_threads_belong_to_the_branch_that_started_them(tmp_path, clock):
    app = belaydb.App(tmp_path / "th.db", clock=clock)

    @app.step(name="s")
    def s(x, n):
        time.sleep(0.03 if x == "A" else 0)
        return f"{x}{n}"

    def two(x):
        return [s(x, 0), s(x, 1)]

    @app.workflow(name="wf")
    async def wf():
        r = await asyncio.gather(asyncio.to_thread(two, "A"), asyncio.to_thread(two, "B"))
        await belaydb.sleep_async(60)
        return r

    h = app.start(wf)
    drain(app)
    clock.advance(61)
    drain(app)
    assert h.result(timeout=5) == [["A0", "A1"], ["B0", "B1"]]


class Custom(BaseException):
    pass


@pytest.mark.parametrize("where", ["workflow", "step", "async", "async step", "branch", "cancel"])
def test_exit_in_workflow_code_fails_the_run_once(tmp_path, where):
    """`sys.exit` (argparse calls it) used to give the run back at once: the
    worker ran it again without end, hundreds of times a second. In a parallel
    branch it stopped the event loop, and with it every async run."""
    app = belaydb.App(tmp_path / "exit.db")
    calls = []

    def leave():
        calls.append(1)
        assert len(calls) < 5, "runs again and again"
        raise SystemExit("bye") if len(calls) % 2 else Custom("bye")

    @app.step()
    def step():
        leave()

    @app.step()
    async def async_step():
        leave()

    @app.step()
    async def slow():
        await asyncio.sleep(0.3)
        return "fine"

    @app.workflow()
    def sync_wf():
        leave() if where == "workflow" else step()

    @app.workflow()
    async def async_wf():
        if where == "async":
            leave()
        elif where == "async step":
            await async_step()
        elif where == "branch":
            await asyncio.gather(async_step(), slow())
        else:
            calls.append(1)
            asyncio.current_task().cancel()
            await asyncio.sleep(5)

    @app.workflow()
    async def other():
        return [await slow(), await slow()]

    wf = sync_wf if where in ("workflow", "step") else async_wf
    beside = app.start(other)
    handle = app.start(wf)
    worker = threading.Thread(
        target=app.run_worker, kwargs={"until_idle": True, "poll_interval": 0.01}, daemon=True
    )
    worker.start()
    worker.join(20)
    assert not worker.is_alive(), "the worker hangs"
    with pytest.raises(belaydb.WorkflowFailedError) as e:
        handle.result(timeout=0)
    expected = "CancelledError" if where == "cancel" else "SystemExit"
    assert e.value.error_type == expected
    assert e.value.message == ("" if where == "cancel" else "bye")
    assert calls == [1]
    assert beside.result(timeout=0) == ["fine", "fine"]
