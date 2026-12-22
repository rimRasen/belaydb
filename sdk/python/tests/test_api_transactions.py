"""The user's own SQL and transaction steps (API.md section 15, G5)."""

from __future__ import annotations

import inspect
import threading
import time

import pytest

import belaydb


@pytest.fixture
def clock():
    return belaydb.ManualClock()


@pytest.fixture
def app(tmp_path, clock):
    app = belaydb.App(tmp_path / "t.db", clock=clock)
    with app.transaction() as tx:
        tx.execute("CREATE TABLE t (a UNIQUE)")
    return app


def drain(app):
    app.run_worker(until_idle=True, poll_interval=0.01)


def values(app):
    return [a for (a,) in app.query("SELECT a FROM t ORDER BY a")]


def failure(handle):
    with pytest.raises(belaydb.WorkflowFailedError) as e:
        handle.result(timeout=0)
    return e.value


# --- transaction steps


@pytest.mark.parametrize("kind", ["sync", "async"])
def test_g5_sql_and_result_are_recorded_together(app, clock, kind):
    calls = []

    @app.transaction_step(name="add")
    def add(tx: belaydb.Transaction, a: int, *, twice: bool = False) -> tuple:
        calls.append(a)
        assert belaydb.current_workflow_id() == "r" and belaydb.idempotency_key()
        tx.execute("INSERT INTO t VALUES (?)", (a * 2 if twice else a,))
        assert (a,) not in app.query("SELECT a FROM t").fetchall()
        return (a, "ok")

    if kind == "sync":

        @app.workflow(name="wf")
        def wf():
            first = add(1)
            belaydb.sleep(5)
            return [first, add(a=2, twice=True)]

    else:

        @app.workflow(name="wf")
        async def wf():
            first = add(1)
            await belaydb.sleep_async(5)
            return [first, add(a=2, twice=True)]

    h = app.start(wf, workflow_id="r")
    drain(app)
    assert values(app) == [1]
    clock.advance(5)
    drain(app)  # replays the first step
    assert h.result(timeout=0) == [[1, "ok"], [2, "ok"]]
    assert values(app) == [1, 4]
    assert calls == [1, 2]
    assert [(s.name, s.ok, s.value) for s in h.history() if s.name == "add"] == [
        ("add", True, [1, "ok"]),
        ("add", True, [2, "ok"]),
    ]


def test_g5_a_failed_attempt_leaves_nothing(app, clock):
    tries = []

    @app.transaction_step(retry=belaydb.Retry(max_attempts=3, initial_backoff=1, max_backoff=1))
    def flaky(tx):
        tries.append(values(app))
        tx.execute("INSERT INTO t VALUES (1)")
        if len(tries) < 3:
            raise ValueError("not yet")
        return "done"

    @app.workflow()
    def wf():
        return flaky()

    h = app.start(wf)
    for _ in range(3):
        drain(app)
        clock.advance(1)
    assert h.result(timeout=0) == "done"
    assert tries == [[], [], []]
    assert values(app) == [1]


def test_errors_reach_the_workflow_like_those_of_any_step(app):
    @app.transaction_step()
    def twice(tx):
        tx.execute("INSERT INTO t VALUES (7)")
        tx.execute("INSERT INTO t VALUES (7)")

    @app.transaction_step()
    def not_json(tx):
        tx.execute("INSERT INTO t VALUES (8)")
        return object()

    @app.transaction_step()
    def too_large(tx):
        tx.execute("INSERT INTO t VALUES (9)")
        return "x" * (3 << 20)

    @app.workflow()
    def wf():
        seen = []
        for step in (twice, not_json, too_large):
            try:
                step()
            except Exception as e:
                seen.append([type(e).__name__, getattr(e, "error_type", None)])
        return seen

    h = app.start(wf)
    drain(app)
    assert h.result(timeout=0) == [
        ["StepError", "SqlError"],
        ["TypeError", None],
        ["PayloadTooLargeError", None],
    ]
    assert values(app) == []


def test_error_at_commit_fails_the_step(app):
    with app.transaction() as tx:
        tx.execute("CREATE TABLE p (id INTEGER PRIMARY KEY)")
        tx.execute("CREATE TABLE c (p REFERENCES p (id) DEFERRABLE INITIALLY DEFERRED)")

    @app.transaction_step()
    def orphan(tx):
        tx.execute("INSERT INTO c VALUES (1)")

    @app.workflow()
    def wf():
        orphan()

    h = app.start(wf)
    drain(app)
    assert "FOREIGN KEY" in failure(h).message
    assert h.history()[0].value["type"] == "SqlError"
    assert app.query("SELECT count(*) FROM c").fetchone() == (0,)


def test_swallowed_end_of_the_transaction_still_fails_the_step(app):
    @app.transaction_step()
    def careless(tx):
        tx.execute("INSERT INTO t VALUES (1)")
        try:
            tx.execute("INSERT OR ROLLBACK INTO t VALUES (1)")
        except belaydb.SqlError:
            pass
        return "fine"

    @app.workflow()
    def wf():
        return careless()

    h = app.start(wf)
    drain(app)
    assert h.history()[0].ok is False
    assert values(app) == []


def test_changed_arguments_diverge_and_check_args_turns_it_off(app, clock):
    args = iter([1, 2, 3, 4])

    def body(tx, a):
        return a

    for name, check in (("checked", True), ("unchecked", False)):
        step = app.transaction_step(name=name, check_args=check)(body)

        @app.workflow(name=name)
        def wf(step=step):
            got = step(next(args))
            belaydb.sleep(1)
            return got

        h = app.start(wf)
        drain(app)
        clock.advance(1)
        drain(app)
        if check:
            assert failure(h).error_type == "DivergenceError"
        else:
            assert h.result(timeout=0) == 3


def test_called_as_a_plain_function(app):
    @app.transaction_step()
    def add(tx, a):
        tx.execute("INSERT INTO t VALUES (?)", [a])
        if a < 0:
            raise ValueError("negative")
        return (a,)

    assert add(1) == (1,)  # not through JSON
    with pytest.raises(ValueError):
        add(-1)

    @app.step()
    def outer():
        return add(2)

    @app.workflow()
    def wf():
        return outer()

    h = app.start(wf)
    drain(app)
    assert h.result(timeout=0) == [2]
    assert [s.name for s in h.history()] == [outer.__qualname__]
    assert values(app) == [1, 2]


def test_definition_errors(app):
    with pytest.raises(TypeError, match="parentheses"):
        app.transaction_step(lambda tx: None)
    with pytest.raises(TypeError, match="plain `def`"):

        @app.transaction_step()
        async def a(tx): ...

    for fn in (lambda: None, lambda *, tx: None):
        with pytest.raises(TypeError, match="first parameter"):
            app.transaction_step()(fn)
    with pytest.raises(TypeError):
        app.transaction_step(retry=3)
    with pytest.raises(TypeError):
        app.transaction_step(check_args=1)

    @app.transaction_step()
    def ok(tx, a: int, b=2): ...

    assert list(inspect.signature(ok).parameters) == ["a", "b"]


# --- app.transaction, app.query


def test_transaction_commits_or_undoes(app):
    with app.transaction() as tx:
        tx.execute("INSERT INTO t VALUES (1)")
        assert values(app) == []
    with pytest.raises(KeyError):
        with app.transaction() as tx:
            tx.execute("INSERT INTO t VALUES (2)")
            raise KeyError
    assert values(app) == [1]
    with pytest.raises(belaydb.SqlError):  # over
        tx.execute("SELECT 1")
    app.start(app.workflow(name="w")(lambda: None))  # not blocked


def test_refused_in_workflow_code_but_not_in_steps(app):
    @app.step()
    def inside():
        with app.transaction() as tx:
            tx.execute("INSERT INTO t VALUES (1)")
        return values(app)

    @app.workflow()
    def wf():
        for use in (lambda: app.query("SELECT 1"), lambda: app.transaction().__enter__()):
            with pytest.raises(RuntimeError, match="only in a step"):
                use()
        return inside()

    h = app.start(wf)
    drain(app)
    assert h.result(timeout=0) == [1]


def test_values_params_and_results(app):
    row = (None, True, -(2**63), 1.5, "ä\0b", b"\0\xff")
    r = app.query("SELECT ? AS n, ?, ?, ?, ?, ? AS last", row)
    assert r.columns[0] == "n" and r.columns[-1] == "last"
    assert (r.rowcount, r.lastrowid) == (0, None)
    got = r.fetchone()
    assert got == (None, 1, -(2**63), 1.5, "ä\0b", b"\0\xff")
    assert [type(v) for v in got[1:]] == [int, int, float, str, bytes]
    assert r.fetchone() is None and r.fetchall() == []

    assert app.query("SELECT :a, @b, $a", {"a": 1, "b": 2}).fetchall() == [(1, 2, 1)]
    r = app.query("VALUES (1), (2), (3)")
    assert next(iter(r)) == (1,) and r.fetchall() == [(2,), (3,)]

    with app.transaction() as tx:
        r = tx.execute("INSERT INTO t VALUES (5), (6)")
        assert (r.rowcount, r.lastrowid) == (2, 2)

    for bad, error in [
        ((2**63,), OverflowError),
        (([],), TypeError),
        ("a", TypeError),
        ({1: 1}, TypeError),
        ((), belaydb.SqlError),
        ((1, 2), belaydb.SqlError),
        ({"a": 1}, belaydb.SqlError),
    ]:
        with pytest.raises(error):
            app.query("SELECT ?", bad)


def test_sql_errors_carry_the_code_and_undo_one_statement(app):
    with app.transaction() as tx:
        tx.execute("INSERT INTO t VALUES (1)")
        with pytest.raises(belaydb.SqlError, match="UNIQUE") as e:
            tx.execute("INSERT INTO t VALUES (2), (1)")
        assert e.value.sqlite_errorcode == 2067
        assert isinstance(e.value, belaydb.BelayError)
        assert not isinstance(e.value, belaydb.StorageError)
    assert values(app) == [1]


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM workflows",
        "DELETE FROM steps",
        "CREATE TABLE belaydb_x (a)",
        "COMMIT",
        "ATTACH ':memory:' AS x",
        "PRAGMA user_version = 9",
        "CREATE TEMP TABLE x (a)",
        "SELECT 1; SELECT 2",
    ],
)
def test_what_belongs_to_belaydb_is_refused(app, sql):
    with app.transaction() as tx:
        with pytest.raises(belaydb.SqlError):
            tx.execute(sql)
    with pytest.raises(belaydb.SqlError):
        app.query("INSERT INTO t VALUES (1)")


def test_writing_beside_the_transaction_raises_at_once(app):
    wf = app.workflow(name="w")(lambda: None)
    with app.transaction() as tx:
        for use in (lambda: app.start(wf), lambda: app.transaction().__enter__()):
            with pytest.raises(belaydb.BelayError, match="transaction"):
                use()
        # Another thread only waits.
        other = threading.Thread(target=app.start, args=(wf,), kwargs={"workflow_id": "o"})
        other.start()
        tx.execute("INSERT INTO t VALUES (1)")
    other.join(10)
    assert app.handle("o").status() == "pending"
    assert values(app) == [1]


def test_too_slow(tmp_path):
    app = belaydb.App(tmp_path / "s.db", transaction_timeout=0.1)
    with app.transaction() as tx:
        tx.execute("CREATE TABLE t (a)")

    @app.transaction_step()
    def slow(tx):
        tx.execute("INSERT INTO t VALUES (1)")
        time.sleep(0.5)

    @app.workflow()
    def wf():
        slow()

    h = app.start(wf)
    drain(app)
    assert h.history()[0].value["type"] == "SqlError"
    assert "0.1" in h.history()[0].value["message"] or "100" in h.history()[0].value["message"]
    assert values(app) == []
    for bad, error in ((0, ValueError), ("1", TypeError)):
        with pytest.raises(error):
            belaydb.App(tmp_path / "x.db", transaction_timeout=bad)


def test_g6_nothing_is_written_once_the_lease_is_lost(app, clock):
    done = threading.Event()

    @app.transaction_step()
    def outlived(tx):
        if not done.is_set():
            done.set()
            tx.execute("INSERT INTO t VALUES ('first')")
            clock.advance(3600)
        else:
            tx.execute("INSERT INTO t VALUES ('second')")

    @app.workflow()
    def wf():
        outlived()

    h = app.start(wf)
    drain(app)
    assert h.status() == "completed"
    assert values(app) == ["second"]
