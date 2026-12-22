"""SDK unit tests: decorators, steps, replay, retries, sleep, handles (API.md 2-5, 8-10)."""

from __future__ import annotations

import asyncio
import logging
import threading

import pytest

import belaydb
from belaydb import _native


@pytest.fixture
def clock():
    return belaydb.ManualClock()


@pytest.fixture
def app(tmp_path, clock):
    a = belaydb.App(tmp_path / "app.db", clock=clock)
    yield a
    a.close()


def drain(app):
    app.run_worker(until_idle=True, poll_interval=0.01)


# --------------------------------------------------------------- errors


def test_native_errors_are_reexported():
    assert belaydb.BelayError is _native.BelayError
    for name in ("StorageError", "NotFoundError", "AlreadyFinishedError", "LeaseLostError",
                 "DivergenceError"):
        assert getattr(belaydb, name) is getattr(_native, name)
    for name in ("StepError", "WorkflowConflictError", "WorkflowFailedError",
                 "WorkflowCancelledError", "NotInWorkflowError", "NotInStepError"):
        assert issubclass(getattr(belaydb, name), belaydb.BelayError)
    assert issubclass(belaydb.DurabilityWarning, UserWarning)
    assert belaydb.ManualClock is _native.ManualClock


def test_durability_warning_on_synchronous_normal(tmp_path):
    with pytest.warns(belaydb.DurabilityWarning):
        belaydb.App(tmp_path / "n.db", synchronous="normal").close()


def test_storage_refusal_raises_storage_error(tmp_path):
    import sqlite3

    p = tmp_path / "foreign.db"
    con = sqlite3.connect(p)
    con.execute("CREATE TABLE t (x)")
    con.close()
    with pytest.raises(belaydb.StorageError):
        belaydb.App(p)


def test_closed_app_raises(tmp_path):
    with belaydb.App(tmp_path / "c.db") as app:

        @app.workflow()
        def wf():
            return 1

    with pytest.raises(belaydb.BelayError):
        app.start(wf)
    with pytest.raises(belaydb.BelayError):
        app.handle("x").status()
    with pytest.raises(belaydb.BelayError):
        app.run_worker(until_idle=True)


# ------------------------------------------------------------ decorators


def test_decorator_validation(app):
    @app.workflow(name="dup")
    def dup():
        pass

    with pytest.raises(ValueError):

        @app.workflow(name="dup")
        def other():
            pass

    with pytest.raises(TypeError):

        @app.step(timeout=1.0)
        def sync_with_timeout():
            pass

    with pytest.raises(TypeError):
        app.start(lambda: None)
    for bad in (dict(max_attempts=0), dict(initial_backoff=-1), dict(initial_backoff=5, max_backoff=1),
                dict(max_attempts=1.5)):
        with pytest.raises(ValueError):
            belaydb.Retry(**bad)
    assert belaydb.Retry() == belaydb.Retry(max_attempts=3, initial_backoff=1.0, max_backoff=60.0)


def test_default_names_are_qualnames(app):
    @app.step()
    def s():
        return 1

    @app.workflow()
    def wf():
        return s()

    h = app.start(wf)
    drain(app)
    assert app._engine.get(h.workflow_id)["name"] == wf.__qualname__
    assert [r.name for r in h.history()] == [s.__qualname__]


def test_step_outside_workflow_is_plain_call(app):
    @app.step(retry=belaydb.Retry(max_attempts=5))
    def s(x):
        with pytest.raises(belaydb.NotInStepError):
            belaydb.idempotency_key()
        return (x, x)

    assert s(2) == (2, 2)  # no JSON round trip outside a workflow
    with pytest.raises(belaydb.NotInStepError):
        belaydb.idempotency_key()
    with pytest.raises(belaydb.NotInWorkflowError):
        belaydb.sleep(1)
    with pytest.raises(belaydb.NotInWorkflowError):
        asyncio.run(belaydb.sleep_async(1))


# --------------------------------------------------- execution and replay


def test_replay_returns_recorded_results_without_rerunning(app, clock):
    calls = {"a": 0, "b": 0}

    @app.step()
    def a(x):
        calls["a"] += 1
        return {"v": x, "t": (1, 2)}

    @app.step()
    def b(v):
        calls["b"] += 1
        return v * 2

    seen = []

    @app.workflow()
    def wf(x, *, k):
        r = a(x)
        seen.append(r)
        belaydb.sleep(5)
        return b(r["v"]) + k

    h = app.start(wf, 3, k=100, workflow_id="r1")
    drain(app)
    assert h.status() == "pending"
    assert calls == {"a": 1, "b": 0}
    clock.advance(5)
    drain(app)
    assert h.result() == 106
    assert calls == {"a": 1, "b": 1}
    # First run and replay saw the same, JSON-decoded value (tuple -> list).
    assert seen == [{"v": 3, "t": [1, 2]}, {"v": 3, "t": [1, 2]}]
    hist = h.history()
    assert [(r.index, r.name, r.ok) for r in hist] == [
        (0, a.__qualname__, True),
        (1, "belaydb.sleep", True),
        (2, b.__qualname__, True),
    ]
    assert hist[1].value == {"sleep_until_ms": clock.now_ms()}
    assert isinstance(hist[0], belaydb.StepRecord)


def test_input_stored_as_args_kwargs_json(app):
    @app.workflow()
    def wf(*args, **kwargs):
        return [args, kwargs]

    h = app.start(wf, 1, (2, 3), x={"y": None})
    lease_input = app._engine.get(h.workflow_id)
    assert lease_input["status"] == "pending"
    [lease] = app._engine.claim("peek", 1)
    import json

    assert lease.input_encoding == "json"
    assert json.loads(lease.input) == {"args": [1, [2, 3]], "kwargs": {"x": {"y": None}}}
    app._engine.release(lease)
    drain(app)
    assert h.result() == [[1, [2, 3]], {"x": {"y": None}}]


def test_non_serializable_values(app):
    @app.workflow()
    def wf(x=None):
        return x

    with pytest.raises(TypeError):
        app.start(wf, object())

    @app.step()
    def bad():
        return object()

    @app.workflow()
    def wf2():
        try:
            bad()
        except TypeError:
            return "type error raised in step call"

    h = app.start(wf2)
    drain(app)
    assert h.result() == "type error raised in step call"
    assert h.history() == []

    @app.workflow()
    def wf3():
        return {1, 2}

    h3 = app.start(wf3)
    drain(app)
    with pytest.raises(belaydb.WorkflowFailedError) as info:
        h3.result()
    assert info.value.error_type == "TypeError"


def test_idempotency_key_stable_per_step(app, clock):
    keys = []

    @app.step(retry=belaydb.Retry(max_attempts=2, initial_backoff=1, max_backoff=1))
    def s():
        keys.append(belaydb.idempotency_key())
        if len(keys) == 1:
            raise RuntimeError("once")
        return belaydb.idempotency_key()

    @app.step()
    def t():
        return belaydb.idempotency_key()

    @app.workflow()
    def wf():
        return [s(), t()]

    h = app.start(wf, workflow_id="ik")
    drain(app)
    clock.advance(1)
    drain(app)
    k0, k1 = h.result()
    assert keys == [k0, k0]
    assert k0 == _native.step_idempotency_key("ik", 0)
    assert k1 == _native.step_idempotency_key("ik", 1) != k0


# --------------------------------------------------------------- retries


def test_retries_then_give_up_raises_step_error_also_on_replay(app, clock):
    calls = {"n": 0}

    @app.step(name="flaky", retry=belaydb.Retry(max_attempts=3, initial_backoff=2, max_backoff=4))
    def flaky():
        calls["n"] += 1
        raise ValueError(f"boom {calls['n']}")

    errors = []

    @app.workflow()
    def wf():
        try:
            flaky()
        except belaydb.StepError as e:
            errors.append((e.step_name, e.error_type, e.message, e.attempts))
        belaydb.sleep(1)
        return "handled"

    h = app.start(wf)
    drain(app)
    assert calls["n"] == 1 and h.status() == "pending"
    # Backoff with equal jitter: in [1, 2] s after failure 1.
    clock.advance(0.9)
    drain(app)
    assert calls["n"] == 1
    clock.advance(1.1)
    drain(app)
    assert calls["n"] == 2
    clock.advance(4)
    drain(app)
    assert calls["n"] == 3
    assert errors == [("flaky", "ValueError", "boom 3", 3)]
    clock.advance(1)
    drain(app)
    assert h.result() == "handled"
    assert calls["n"] == 3
    # The replay raised the same StepError, attempts included.
    assert errors == [("flaky", "ValueError", "boom 3", 3)] * 2
    [rec, _sleep] = h.history()
    assert rec == belaydb.StepRecord(0, "flaky", False, {"type": "ValueError", "message": "boom 3"})


def test_default_is_no_retry_and_uncaught_step_error_fails_run(app):
    calls = {"n": 0}

    @app.step()
    def once():
        calls["n"] += 1
        raise KeyError("k")

    @app.workflow()
    def wf():
        once()

    h = app.start(wf)
    drain(app)
    assert calls["n"] == 1
    with pytest.raises(belaydb.WorkflowFailedError) as info:
        h.result()
    assert info.value.error_type == "StepError"
    assert h.status() == "failed"


def test_except_exception_does_not_swallow_suspension(app, clock):
    calls = {"n": 0}

    @app.step(retry=belaydb.Retry(max_attempts=2, initial_backoff=1, max_backoff=1))
    def flaky():
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("x")
        return "ok"

    @app.workflow()
    def wf():
        try:
            belaydb.sleep(3)
        except Exception:
            return "swallowed sleep"
        try:
            return flaky()
        except Exception:
            return "swallowed retry"

    h = app.start(wf)
    drain(app)
    assert h.status() == "pending"
    clock.advance(3)
    drain(app)
    assert h.status() == "pending" and calls["n"] == 1
    clock.advance(1)
    drain(app)
    assert h.result() == "ok"


def test_base_exception_in_step_is_not_a_step_failure(app):
    """It fails the run (D169), without a retry of the step or a record of it."""

    class Interrupt(BaseException):
        pass

    calls = []

    @app.step(retry=belaydb.Retry(max_attempts=5))
    def s():
        calls.append(1)
        raise Interrupt()

    @app.workflow()
    def wf():
        s()

    h = app.start(wf)
    app.run_worker(until_idle=True, poll_interval=0.01)
    with pytest.raises(belaydb.WorkflowFailedError) as e:
        h.result(timeout=0)
    assert e.value.error_type == "Interrupt"
    assert h.history() == []
    assert calls == [1]


# ------------------------------------------------------------------ sleep


def test_sleep_rules(app, clock):
    @app.step()
    def in_step():
        belaydb.sleep(1)

    @app.workflow()
    def wf():
        belaydb.sleep(0)  # records a step, does not suspend
        with pytest.raises(ValueError):
            belaydb.sleep(-1)
        try:
            in_step()
        except belaydb.StepError as e:
            return e.error_type
        return None

    h = app.start(wf)
    drain(app)
    assert h.result() == "NotInWorkflowError"
    assert [r.name for r in h.history()][0] == "belaydb.sleep"


def test_sleep_async_in_sync_workflow_is_type_error_when_awaited(app):
    @app.workflow()
    def wf():
        coro = belaydb.sleep_async(1)
        try:
            asyncio.run(coro)
        except TypeError:
            return "type error"

    h = app.start(wf)
    drain(app)
    assert h.result() == "type error"


def test_swallowed_divergence_still_fails_run(app, clock):
    use_b = {"on": False}

    @app.step()
    def a():
        return 1

    @app.step()
    def b():
        return 2

    @app.workflow()
    def wf():
        try:
            (b if use_b["on"] else a)()
        except BaseException:  # noqa: B036 - the documented misuse
            return "swallowed"
        belaydb.sleep(1)
        return "done"

    h = app.start(wf)
    drain(app)
    use_b["on"] = True
    clock.advance(1)
    drain(app)
    with pytest.raises(belaydb.WorkflowFailedError) as info:
        h.result()
    assert info.value.error_type == "DivergenceError"


# ------------------------------------------------------------- divergence


def test_divergence_fails_the_run(app, clock):
    use_b = {"on": False}

    @app.step()
    def a():
        return 1

    @app.step()
    def b():
        return 2

    @app.workflow()
    def wf():
        try:
            (b if use_b["on"] else a)()
        except Exception:
            return "swallowed divergence"
        belaydb.sleep(1)
        return "done"

    h = app.start(wf)
    drain(app)
    use_b["on"] = True
    clock.advance(1)
    drain(app)
    with pytest.raises(belaydb.WorkflowFailedError) as info:
        h.result()
    assert info.value.error_type == "DivergenceError"


# ---------------------------------------------------------------- handles


def test_start_idempotent_and_conflict(app):
    runs = {"n": 0}

    @app.workflow()
    def wf(x):
        runs["n"] += 1
        return x

    @app.workflow()
    def other():
        return 0

    h1 = app.start(wf, 1, workflow_id="same")
    h2 = app.start(wf, 2, workflow_id="same")
    assert h1.workflow_id == h2.workflow_id == "same"
    with pytest.raises(belaydb.WorkflowConflictError):
        app.start(other, workflow_id="same")
    drain(app)
    assert runs["n"] == 1
    assert h2.result() == 1  # the first start's input
    h3 = app.start(wf, 3)
    assert len(h3.workflow_id) == 36  # uuid4


def test_handle_status_result_cancel_history(app):
    @app.workflow()
    def ok():
        return "fine"

    @app.workflow()
    def bad():
        raise LookupError("nope")

    @app.workflow()
    def never():
        return None

    with pytest.raises(belaydb.NotFoundError):
        app.handle("missing").status()
    with pytest.raises(belaydb.NotFoundError):
        app.handle("missing").result()
    with pytest.raises(belaydb.NotFoundError):
        app.handle("missing").history()
    with pytest.raises(belaydb.NotFoundError):
        app.handle("missing").cancel()

    hc = app.start(never)
    with pytest.raises(TimeoutError):
        hc.result(timeout=0.05, poll_interval=0.01)
    hc.cancel()
    hc.cancel()  # no-op
    assert hc.status() == "cancelled"
    with pytest.raises(belaydb.WorkflowCancelledError):
        hc.result()

    ho, hb = app.start(ok), app.start(bad)
    drain(app)
    assert ho.status() == "completed" and ho.result() == "fine"
    with pytest.raises(belaydb.WorkflowFailedError) as info:
        hb.result()
    assert (info.value.error_type, info.value.message) == ("LookupError", "nope")
    with pytest.raises(belaydb.AlreadyFinishedError):
        ho.cancel()
    with pytest.raises(belaydb.AlreadyFinishedError):
        hb.cancel()
    assert app.handle(ho.workflow_id).result() == "fine"


def test_payloads_never_logged(app, clock, caplog):
    secret = "s3cr3t-payload"

    @app.step(retry=belaydb.Retry(max_attempts=2, initial_backoff=1, max_backoff=1))
    def s(x):
        raise ValueError(x)

    @app.workflow()
    def wf(x):
        try:
            s(x)
        except belaydb.StepError:
            pass
        raise RuntimeError(x)

    with caplog.at_level(logging.DEBUG, logger="belaydb"):
        h = app.start(wf, secret)
        drain(app)
        clock.advance(1)
        drain(app)
    assert h.status() == "failed"
    assert secret not in caplog.text
