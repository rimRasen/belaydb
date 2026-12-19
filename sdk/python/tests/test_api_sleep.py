"""Acceptance tests for API.md section 5 (durable sleep and suspension).

Black-box, from sdk/python/API.md alone. G8 (durable timers: never woken
before the deadline) is checked with a ManualClock.
"""

from __future__ import annotations

import pytest

import belaydb

FAST = 0.01


@pytest.fixture
def clock():
    return belaydb.ManualClock()


@pytest.fixture
def app(tmp_path, clock):
    a = belaydb.App(tmp_path / "sleep.db", clock=clock)
    yield a
    a.close()


def run(app):
    app.run_worker(until_idle=True, poll_interval=FAST)


def test_s5_sleep_outside_workflow_raises():
    with pytest.raises(belaydb.NotInWorkflowError):
        belaydb.sleep(1)


def test_s5_sleep_inside_step_raises_not_in_workflow(app):
    @app.step()
    def s():
        try:
            belaydb.sleep(1)
        except belaydb.NotInWorkflowError:
            return "raised"
        return "slept"

    @app.workflow()
    def wf():
        return s()

    h = app.start(wf)
    run(app)
    assert h.result(timeout=5) == "raised"


def test_s5_negative_sleep_raises_value_error(app):
    @app.workflow()
    def wf():
        try:
            belaydb.sleep(-1)
        except ValueError:
            return "ValueError"
        return "slept"

    h = app.start(wf)
    run(app)
    assert h.result(timeout=5) == "ValueError"


def test_s5_sleep_zero_records_a_step_and_returns(app, clock):
    @app.step(name="after")
    def after():
        return "after"

    @app.workflow()
    def wf():
        belaydb.sleep(0)
        return after()

    h = app.start(wf)
    t0 = clock.now_ms()
    run(app)  # no clock advance: sleep(0) does not suspend
    assert h.result(timeout=5) == "after"
    hist = h.history()
    assert [r.index for r in hist] == [0, 1]
    assert hist[0].value == {"sleep_until_ms": t0}
    assert hist[1].name == "after"


def test_s5_g8_sleep_suspends_until_deadline(app, clock):
    reached = []

    @app.workflow()
    def wf():
        belaydb.sleep(60)
        reached.append(1)
        return "woke"

    h = app.start(wf)
    run(app)
    assert h.status() == "pending" and reached == []
    clock.advance(59.999)
    run(app)
    assert h.status() == "pending" and reached == []
    clock.advance(0.001)
    run(app)
    assert h.result(timeout=5) == "woke"
    assert reached == [1]


def test_s5_replayed_sleep_returns_immediately(app, clock):
    @app.workflow()
    def wf():
        belaydb.sleep(10)
        belaydb.sleep(10)
        return "two naps"

    h = app.start(wf)
    run(app)
    clock.advance(10)
    run(app)
    # The first sleep was replayed without suspending again; the second one
    # suspended now.
    assert h.status() == "pending"
    assert len(h.history()) == 2
    clock.advance(10)
    run(app)
    assert h.result(timeout=5) == "two naps"


def test_s5_float_seconds(app, clock):
    @app.workflow()
    def wf():
        belaydb.sleep(1.5)
        return "ok"

    h = app.start(wf)
    t0 = clock.now_ms()
    run(app)
    assert h.history()[0].value == {"sleep_until_ms": t0 + 1500}
    clock.advance(1.4)
    run(app)
    assert h.status() == "pending"
    clock.advance(0.1)
    run(app)
    assert h.result(timeout=5) == "ok"


def test_s5_suspension_not_swallowed_by_except_exception(app, clock):
    @app.workflow()
    def wf():
        try:
            belaydb.sleep(5)
        except Exception:  # noqa: BLE001 - this is the point of the test
            return "swallowed"
        return "slept"

    h = app.start(wf)
    run(app)
    assert h.status() == "pending"
    clock.advance(5)
    run(app)
    assert h.result(timeout=5) == "slept"


def test_s5_retry_suspension_not_swallowed_by_except_exception(app, clock):
    calls = []

    @app.step(retry=belaydb.Retry(max_attempts=2, initial_backoff=1.0, max_backoff=1.0))
    def flaky():
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("transient")
        return "ok"

    @app.workflow()
    def wf():
        try:
            return flaky()
        except Exception as e:  # noqa: BLE001 - this is the point of the test
            return f"caught {type(e).__name__}"

    h = app.start(wf)
    run(app)
    assert h.status() == "pending"
    clock.advance(1)
    run(app)
    assert h.result(timeout=5) == "ok"
    assert len(calls) == 2


def test_s5_suspension_not_swallowed_by_finally_or_context(app, clock):
    # Code in `finally` runs on unwind but must not turn the suspension into
    # a completion.
    events = []

    @app.workflow()
    def wf():
        try:
            belaydb.sleep(5)
            events.append("after sleep")
        finally:
            events.append("finally")
        return "done"

    h = app.start(wf)
    run(app)
    assert h.status() == "pending"
    clock.advance(5)
    run(app)
    assert h.result(timeout=5) == "done"
    assert events[-2:] == ["after sleep", "finally"]
