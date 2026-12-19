"""Acceptance tests for API.md section 3 (defining workflows and steps).

Black-box: written from sdk/python/API.md alone, against the public `belaydb`
package. Every test cites the section and bullet it checks. Time-based
behaviour uses `belaydb.ManualClock` (section 9) so nothing waits in real time.
"""

from __future__ import annotations

import json

import pytest

import belaydb

FAST = 0.01  # poll_interval for run_worker, so idle waits stay short


@pytest.fixture
def clock():
    return belaydb.ManualClock()


@pytest.fixture
def app(tmp_path, clock):
    a = belaydb.App(tmp_path / "defs.db", clock=clock)
    yield a
    a.close()


def run(app):
    app.run_worker(until_idle=True, poll_interval=FAST)


def drive(app, clock, handle, *, advance=120.0, rounds=30):
    """Run workers and advance the manual clock until the run is finished."""
    for _ in range(rounds):
        run(app)
        if handle.status() != "pending":
            return
        clock.advance(advance)
    pytest.fail(f"run {handle.workflow_id} still pending after {rounds} rounds")


# --- Decorators and names (3: "Both are called with parentheses", "Name") ----


def test_s3_decorators_with_parentheses_return_callables(app):
    @app.step()
    def s():
        return 1

    @app.workflow()
    def wf():
        return s()

    assert callable(s) and callable(wf)
    h = app.start(wf)
    run(app)
    assert h.result(timeout=5) == 1


def test_s3_default_step_name_is_qualname(app):
    @app.step()
    def my_step():
        return "x"

    @app.workflow()
    def wf():
        return my_step()

    h = app.start(wf)
    run(app)
    [rec] = h.history()
    # The original function's __qualname__ (section 3, "Name"), computed here
    # independently of whatever wrapper the decorator returns.
    assert rec.name == "test_s3_default_step_name_is_qualname.<locals>.my_step"


def test_s3_explicit_step_name_is_recorded(app):
    @app.step(name="charge-card")
    def s():
        return 1

    @app.workflow()
    def wf():
        return s()

    h = app.start(wf)
    run(app)
    assert [r.name for r in h.history()] == ["charge-card"]


def test_s3_duplicate_workflow_name_raises_value_error(app):
    @app.workflow(name="dup")
    def a():
        return 1

    with pytest.raises(ValueError):

        @app.workflow(name="dup")
        def b():
            return 2


def test_s3_duplicate_default_workflow_name_raises_value_error(app):
    def make():
        def same():  # identical __qualname__ both times
            return 1

        return same

    app.workflow()(make())
    with pytest.raises(ValueError):
        app.workflow()(make())


def test_s3_same_workflow_name_in_two_apps_is_fine(tmp_path):
    # The rule is per App ("Two workflows with the same name in one App").
    with belaydb.App(tmp_path / "a.db") as a1, belaydb.App(tmp_path / "b.db") as a2:

        @a1.workflow(name="w")
        def w1():
            return 1

        @a2.workflow(name="w")
        def w2():
            return 2


def test_s3_step_names_need_not_be_unique(app):
    @app.step(name="same")
    def a():
        return "a"

    @app.step(name="same")
    def b():
        return "b"

    @app.workflow()
    def wf():
        return [a(), b()]

    h = app.start(wf)
    run(app)
    assert h.result(timeout=5) == ["a", "b"]
    assert [(r.index, r.name) for r in h.history()] == [(0, "same"), (1, "same")]


# --- Step identity (3: "Step identity ... including belaydb.sleep calls") ----


def test_s3_step_index_counts_sleeps_in_call_order(app, clock):
    @app.step(name="a")
    def a():
        return 1

    @app.step(name="b")
    def b():
        return 2

    @app.workflow()
    def wf():
        a()
        belaydb.sleep(5)
        b()
        return "done"

    h = app.start(wf)
    drive(app, clock, h)
    hist = h.history()
    assert [r.index for r in hist] == [0, 1, 2]
    assert hist[0].name == "a" and hist[2].name == "b"
    assert set(hist[1].value) == {"sleep_until_ms"}


# --- Calling a step outside a workflow (3) -----------------------------------


def test_s3_step_outside_workflow_runs_plainly(app):
    calls = []

    @app.step(retry=belaydb.Retry(max_attempts=5, initial_backoff=1.0, max_backoff=1.0))
    def s(x):
        calls.append(x)
        return (x, x)  # tuple: no JSON round-trip outside a workflow

    assert s(3) == (3, 3)
    assert isinstance(s(4), tuple)
    assert calls == [3, 4]


def test_s3_step_outside_workflow_raises_original_exception_once(app):
    calls = []

    @app.step(retry=belaydb.Retry(max_attempts=5, initial_backoff=1.0, max_backoff=1.0))
    def s():
        calls.append(1)
        raise KeyError("boom")

    with pytest.raises(KeyError):
        s()
    assert calls == [1]  # "no durability, retries or timeout"


def test_s3_idempotency_key_in_step_outside_workflow_raises(app):
    @app.step()
    def s():
        return belaydb.idempotency_key()

    with pytest.raises(belaydb.NotInStepError):
        s()


# --- Memoization (3: "Inside a workflow", items 1 and 2) ---------------------


def test_s3_recorded_step_does_not_rerun_on_replay_after_sleep(app, clock):
    counts = {"a": 0, "b": 0, "body": 0}

    @app.step()
    def a():
        counts["a"] += 1
        return "A"

    @app.step()
    def b(x):
        counts["b"] += 1
        return x + "B"

    @app.workflow()
    def wf():
        counts["body"] += 1
        x = a()
        belaydb.sleep(10)
        return b(x)

    h = app.start(wf)
    run(app)
    assert h.status() == "pending"
    assert counts == {"a": 1, "b": 0, "body": 1}
    clock.advance(10)
    run(app)
    assert h.result(timeout=5) == "AB"
    # The body was replayed from the start (section 5), `a` was not re-run.
    assert counts == {"a": 1, "b": 1, "body": 2}


def test_s3_recorded_step_does_not_rerun_on_replay_after_retry(app, clock):
    counts = {"good": 0, "flaky": 0}

    @app.step()
    def good():
        counts["good"] += 1
        return 1

    @app.step(retry=belaydb.Retry(max_attempts=3, initial_backoff=1.0, max_backoff=1.0))
    def flaky():
        counts["flaky"] += 1
        if counts["flaky"] < 3:
            raise RuntimeError("transient")
        return 2

    @app.workflow()
    def wf():
        return good() + flaky()

    h = app.start(wf)
    drive(app, clock, h)
    assert h.result(timeout=5) == 3
    assert counts == {"good": 1, "flaky": 3}


def test_s3_step_args_are_passed_through(app):
    @app.step()
    def add(a, b, *, c=0):
        return a + b + c

    @app.workflow()
    def wf(x):
        return add(x, 2, c=3)

    h = app.start(wf, 10)
    run(app)
    assert h.result(timeout=5) == 15


# --- JSON round-trip (3: item 2, "Arguments and results") --------------------


def test_s3_step_result_is_json_decoded_on_first_run(app):
    seen = []

    @app.step()
    def s():
        return {"t": (1, 2), 3: "int key"}

    @app.workflow()
    def wf():
        v = s()
        seen.append(v)
        return v

    h = app.start(wf)
    run(app)
    expected = json.loads(json.dumps({"t": (1, 2), 3: "int key"}))
    assert seen == [expected]
    assert isinstance(seen[0]["t"], list)
    assert "3" in seen[0]
    assert h.result(timeout=5) == expected


def test_s3_step_result_same_value_first_run_and_replay(app, clock):
    seen = []

    @app.step()
    def s():
        return (1, (2, 3))

    @app.workflow()
    def wf():
        v = s()
        seen.append(v)
        belaydb.sleep(1)
        return "ok"

    h = app.start(wf)
    drive(app, clock, h)
    assert seen == [[1, [2, 3]], [1, [2, 3]]]


def test_s3_step_none_result(app):
    @app.step()
    def s():
        return None

    @app.workflow()
    def wf():
        return {"v": s()}

    h = app.start(wf)
    run(app)
    assert h.result(timeout=5) == {"v": None}
    assert h.history()[0].value is None and h.history()[0].ok is True


def test_s3_non_json_step_result_raises_type_error_in_step_call(app):
    @app.step()
    def s():
        return {1, 2}  # a set is not JSON-serializable

    @app.workflow()
    def wf():
        try:
            s()
        except TypeError:
            return "TypeError"
        except Exception as e:  # noqa: BLE001 - report what was raised instead
            return f"other:{type(e).__name__}"
        return "no error"

    h = app.start(wf)
    run(app)
    assert h.result(timeout=5) == "TypeError"


def test_s3_workflow_input_args_and_kwargs(app):
    @app.workflow()
    def wf(a, b, *, c, d="dflt"):
        return [a, b, c, d]

    h = app.start(wf, 1, (2, 3), c={"k": "v"})
    run(app)
    # Input is stored as JSON, so the tuple argument arrives as a list.
    assert h.result(timeout=5) == [1, [2, 3], {"k": "v"}, "dflt"]


# --- Failures and retry (3: item 3, "Retry") ----------------------------------


def test_s3_default_is_no_retry(app):
    calls = []

    @app.step()
    def s():
        calls.append(1)
        raise ValueError("nope")

    @app.workflow()
    def wf():
        try:
            s()
        except belaydb.StepError as e:
            return [e.attempts, e.error_type, e.message]
        return "no error"

    h = app.start(wf)
    run(app)  # no clock advance needed: nothing is retried
    assert h.result(timeout=5) == [1, "ValueError", "nope"]
    assert calls == [1]


def test_s3_retry_gives_up_after_max_attempts_with_step_error(app, clock):
    calls = []

    @app.step(name="charge", retry=belaydb.Retry(max_attempts=3, initial_backoff=1.0, max_backoff=1.0))
    def s():
        calls.append(1)
        raise ValueError(f"fail #{len(calls)}")

    @app.workflow()
    def wf():
        try:
            s()
        except belaydb.StepError as e:
            return {
                "step_name": e.step_name,
                "error_type": e.error_type,
                "message": e.message,
                "attempts": e.attempts,
                "is_belay": isinstance(e, belaydb.BelayError),
            }
        return "no error"

    h = app.start(wf)
    drive(app, clock, h)
    assert h.result(timeout=5) == {
        "step_name": "charge",
        "error_type": "ValueError",
        "message": "fail #3",  # the last failure is the recorded one
        "attempts": 3,
        "is_belay": True,
    }
    assert len(calls) == 3


def test_s3_step_error_is_raised_again_on_replay(app, clock):
    calls = []
    caught = []

    @app.step(name="bad")
    def s():
        calls.append(1)
        raise RuntimeError("broken")

    @app.workflow()
    def wf():
        try:
            s()
        except belaydb.StepError as e:
            caught.append((e.step_name, e.error_type, e.message, e.attempts))
        belaydb.sleep(5)  # forces a replay
        return "ok"

    h = app.start(wf)
    drive(app, clock, h)
    assert h.result(timeout=5) == "ok"
    assert calls == [1]
    assert caught == [("bad", "RuntimeError", "broken", 1)] * 2


def test_s3_uncaught_step_error_fails_the_run(app):
    @app.step()
    def s():
        raise ValueError("x")

    @app.workflow()
    def wf():
        s()

    h = app.start(wf)
    run(app)
    with pytest.raises(belaydb.WorkflowFailedError) as info:
        h.result(timeout=5)
    assert info.value.error_type == "StepError"
    assert h.status() == "failed"


def test_s3_failed_step_in_history(app):
    @app.step(name="bad")
    def s():
        raise KeyError("k")

    @app.workflow()
    def wf():
        try:
            s()
        except belaydb.StepError:
            pass
        return 1

    h = app.start(wf)
    run(app)
    [rec] = h.history()
    assert (rec.index, rec.name, rec.ok) == (0, "bad", False)
    assert rec.value == {"type": "KeyError", "message": str(KeyError("k"))}


def test_s3_retry_waits_at_least_half_the_backoff(app, clock):
    # Delays are "exponential, capped, with equal jitter" (D82): the first
    # delay is in [initial/2, initial]. With initial=10 s, 4.9 s is too early
    # and 10 s is always enough.
    calls = []

    @app.step(retry=belaydb.Retry(max_attempts=2, initial_backoff=10.0, max_backoff=60.0))
    def s():
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("once")
        return "ok"

    @app.workflow()
    def wf():
        return s()

    h = app.start(wf)
    run(app)
    assert calls == [1] and h.status() == "pending"
    clock.advance(4.9)
    run(app)
    assert calls == [1] and h.status() == "pending"
    clock.advance(5.1)
    run(app)
    assert h.result(timeout=5) == "ok"
    assert len(calls) == 2


def test_s3_retry_backoff_is_capped_by_max_backoff(app, clock):
    # initial=1, max=2: every delay is <= 2 s, so advancing 2 s per round
    # yields exactly one more attempt per round.
    calls = []

    @app.step(retry=belaydb.Retry(max_attempts=5, initial_backoff=1.0, max_backoff=2.0))
    def s():
        calls.append(1)
        raise RuntimeError("always")

    @app.workflow()
    def wf():
        try:
            s()
        except belaydb.StepError as e:
            return e.attempts
        return 0

    h = app.start(wf)
    run(app)
    for expected in range(2, 6):
        clock.advance(2.0)
        run(app)
        assert len(calls) == expected
    assert h.result(timeout=5) == 5


def test_s3_retry_construction_and_validation():
    belaydb.Retry()
    belaydb.Retry(max_attempts=1)
    belaydb.Retry(max_attempts=10, initial_backoff=0.5, max_backoff=30.0)
    for bad in (
        dict(max_attempts=0),
        dict(max_attempts=-1),
        dict(initial_backoff=-1.0),
        dict(max_backoff=-1.0),
    ):
        with pytest.raises(ValueError):
            belaydb.Retry(**bad)


# --- Timeout (3: "Timeout") ---------------------------------------------------


def test_s3_timeout_on_sync_step_is_type_error_at_decoration(app):
    with pytest.raises(TypeError):

        @app.step(timeout=1.0)
        def s():
            return 1


def test_s3_timeout_on_async_step_fails_with_timeout_error(app):
    import asyncio

    @app.step(name="slow", timeout=0.05)
    async def slow():
        await asyncio.sleep(30)
        return "never"

    @app.workflow()
    async def wf():
        try:
            await slow()
        except belaydb.StepError as e:
            return [e.step_name, e.error_type, e.attempts]
        return "no error"

    h = app.start(wf)
    run(app)
    assert h.result(timeout=10) == ["slow", "TimeoutError", 1]
    [rec] = h.history()
    assert rec.ok is False and rec.value["type"] == "TimeoutError"


def test_s3_timeout_counts_against_retry_budget(app, clock):
    import asyncio

    calls = []

    @app.step(timeout=0.05, retry=belaydb.Retry(max_attempts=2, initial_backoff=1.0, max_backoff=1.0))
    async def slow():
        calls.append(1)
        if len(calls) == 1:
            await asyncio.sleep(30)
        return "second try"

    @app.workflow()
    async def wf():
        return await slow()

    h = app.start(wf)
    drive(app, clock, h)
    assert h.result(timeout=10) == "second try"
    assert len(calls) == 2


# --- Workflow result (3: "Workflow result") ----------------------------------


def test_s3_workflow_return_value_is_json(app):
    @app.workflow()
    def wf():
        return (1, {"a": (2,)})

    h = app.start(wf)
    run(app)
    assert h.result(timeout=5) == [1, {"a": [2]}]
    assert h.status() == "completed"


def test_s3_workflow_exception_fails_run_with_type_and_message(app):
    @app.workflow()
    def wf():
        raise ValueError("bad thing")

    h = app.start(wf)
    run(app)
    assert h.status() == "failed"
    with pytest.raises(belaydb.WorkflowFailedError) as info:
        h.result(timeout=5)
    assert info.value.error_type == "ValueError"
    assert info.value.message == "bad thing"
