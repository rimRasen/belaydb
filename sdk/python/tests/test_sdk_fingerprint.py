"""A recorded result is only returned for the arguments it was made with
(G10, API.md section 3)."""

import asyncio

import pytest

import belaydb
from belaydb._fingerprint import fingerprint


@pytest.fixture
def clock():
    return belaydb.ManualClock()


@pytest.fixture
def app(tmp_path, clock):
    with belaydb.App(tmp_path / "f.db", clock=clock) as app:
        yield app


def run_twice(app, clock):
    """First execution up to the sleep, then the replay."""
    app.run_worker(until_idle=True)
    clock.advance(60)
    app.run_worker(until_idle=True)


def test_g10_same_step_with_swapped_arguments_is_a_divergence(app, clock):
    executions = []

    @app.step()
    def price(item):
        executions.append(item)
        return f"price of {item}"

    @app.workflow()
    def wf():
        # Stands for anything that is not deterministic, such as which of two
        # parallel branches finished first.
        order = ["a", "b"] if not executions else ["b", "a"]
        got = {item: price(item) for item in order}
        belaydb.sleep(1)
        return got

    h = app.start(wf)
    run_twice(app, clock)
    with pytest.raises(belaydb.WorkflowFailedError) as e:
        h.result(timeout=5)
    assert e.value.error_type == "DivergenceError"
    assert "argument" in e.value.message and "step 0" in e.value.message
    assert executions == ["a", "b"]


def test_g10_swapped_arguments_in_async_steps(app, clock):
    executions = []

    @app.step()
    async def price(item):
        executions.append(item)
        return item

    @app.workflow()
    async def wf():
        order = ["a", "b"] if not executions else ["b", "a"]
        got = await asyncio.gather(*(price(i) for i in order))
        await belaydb.sleep_async(1)
        return got

    h = app.start(wf)
    run_twice(app, clock)
    assert h.status() == "failed"


def test_equal_arguments_written_differently_match(app, clock):
    calls = []

    @app.step()
    def s(a, b=2, *rest, **more):
        return 1

    @app.workflow()
    def wf():
        calls.append(1)
        if len(calls) == 1:
            s(1, 5, k={"x": 1, "y": 2})
        else:
            s(b=5, a=1, k={"y": 2, "x": 1})
        belaydb.sleep(1)
        return "ok"

    h = app.start(wf)
    run_twice(app, clock)
    assert h.result(timeout=5) == "ok"


def test_objects_count_by_type_and_never_break_a_step(app, clock):
    class Client:
        pass

    circular = []
    circular.append(circular)

    @app.step()
    def use(*args):
        return len(args)

    @app.workflow()
    def wf():
        # New objects on every replay, with another repr each time.
        got = [use(Client(), {1, 2}), use({(1, 2): 3}), use(circular), use(float("nan"))]
        belaydb.sleep(1)
        return got

    h = app.start(wf)
    run_twice(app, clock)
    assert h.result(timeout=5) == [2, 1, 1, 1]


def test_plain_arguments_are_checked_next_to_objects(app, clock):
    calls = []

    @app.step()
    def use(client, item):
        return item

    @app.workflow()
    def wf():
        calls.append(1)
        use(object(), len(calls))
        belaydb.sleep(1)

    h = app.start(wf)
    run_twice(app, clock)
    assert h.status() == "failed"


def test_check_args_false_allows_other_arguments(app, clock):
    calls = []

    @app.step(check_args=False)
    def note(when):
        return when

    @app.workflow()
    def wf():
        calls.append(1)
        got = note(len(calls))
        belaydb.sleep(1)
        return got

    h = app.start(wf)
    run_twice(app, clock)
    assert h.result(timeout=5) == 1
    with pytest.raises(TypeError):
        app.step(check_args="no")


def test_a_step_waiting_for_its_retry_may_get_corrected_arguments(app, clock):
    """Nothing is recorded yet, so nothing wrong can be returned; and passing
    the right argument is how one repairs a failing step."""
    calls = []

    @app.step(retry=belaydb.Retry(max_attempts=3, initial_backoff=1, max_backoff=1))
    def fetch(url):
        if url == "bad":
            raise ValueError(url)
        return url

    @app.workflow()
    def wf():
        calls.append(1)
        return fetch("bad" if len(calls) == 1 else "good")

    h = app.start(wf)
    run_twice(app, clock)
    assert h.result(timeout=5) == "good"


def test_failed_run_continues_once_the_arguments_match_again(app, clock):
    arg = ["a"]

    @app.step()
    def s(x):
        return x

    @app.workflow()
    def wf():
        got = s(arg[0])
        belaydb.sleep(1)
        return got

    h = app.start(wf)
    app.run_worker(until_idle=True)
    clock.advance(60)
    arg[0] = "b"
    app.run_worker(until_idle=True)
    assert h.status() == "failed"
    arg[0] = "a"
    h.retry()
    app.run_worker(until_idle=True)
    assert h.result(timeout=5) == "a"


def test_step_error_has_the_real_number_of_tries(app, clock):
    """The limit was raised while the step was waiting; and the stored error
    says nothing about tries, since it would be wrong for all but the last."""
    seen = []

    @app.step(name="s", retry=belaydb.Retry(max_attempts=2, initial_backoff=1, max_backoff=1))
    def s():
        raise ValueError("no")

    @app.workflow()
    def wf():
        try:
            s()
        except belaydb.StepError as e:
            seen.append(e.attempts)
        belaydb.sleep(1)

    app.start(wf, workflow_id="w")
    for _ in range(4):
        app.run_worker(until_idle=True)
        clock.advance(60)
    assert seen == [2, 2]
    [(_, _, kind, data, _, _), _] = app._engine.history("w")
    assert kind == "err" and b"attempts" not in data


def test_given_up_run_is_logged(tmp_path, clock, caplog):
    with belaydb.App(tmp_path / "g.db", clock=clock, max_recoveries=1) as app:

        @app.workflow(name="wf")
        def wf():
            pass

        app.start(wf, workflow_id="poison")
        for _ in range(2):
            app._engine.claim("dead", 1)
            clock.advance(3600)
        app.run_worker(until_idle=True)
        [event] = [r.belaydb for r in caplog.records if r.belaydb["event"] == "run_given_up"]
    assert (event["workflow_id"], event["workflow"]) == ("poison", "wf")


def test_fingerprint_bytes_are_part_of_the_database_format():
    """If this fails, databases with runs in flight would fail those runs.
    Raise VERSION and handle the old one before changing the expected value."""
    args = (None, True, 1, -2.5, "\u00e9", b"x", [1, (2,)], {"b": 1, "a": {3: 4}}, object())
    got = fingerprint(None, args, {"k": "v"})
    assert got is not None and got.hex() == "01ac9ece80b02f339e1c62e48833da38d5"


def test_fingerprint_tells_similar_values_apart():
    values = [
        None, True, False, 0, 1, 1.0, -1, "", "1", b"1", [], [1], [[1]], [1, 1], ["11"], {},
        {"a": 1}, {"a": 2}, {"b": 1}, {1: 1}, {"1": 1}, {"a": 1, "b": 2}, {"a": 2, "b": 1},
        "ab", ["a", "b"], ["ab", ""], ["", "ab"], object(), "object", ValueError(),
    ]
    prints = {fingerprint(None, (v,), {}) for v in values}
    assert None not in prints and len(prints) == len(values)
    assert fingerprint(None, (1,), {}) != fingerprint(None, (), {"a": 1})
    # Arguments that JSON turns into the same data are the same.
    assert fingerprint(None, ((1, 2),), {}) == fingerprint(None, ([1, 2],), {})


def test_fingerprint_is_taken_before_the_step_changes_its_argument(app, clock):
    @app.step()
    def drain(items):
        n = len(items)
        items.clear()
        return n

    @app.workflow()
    def wf():
        n = drain([1, 2, 3])
        belaydb.sleep(1)
        return n

    h = app.start(wf)
    run_twice(app, clock)
    assert h.result(timeout=5) == 3
