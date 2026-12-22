"""Transaction steps when the database itself fails (API.md sections 6, 15)."""

from __future__ import annotations

import belaydb


class FailsOnce:
    """The engine, but the first transaction step can't write to the disk."""

    def __init__(self, engine, where):
        self.engine, self.where, self.failed = engine, where, False

    def __getattr__(self, name):
        return getattr(self.engine, name)

    def begin_step(self, *args):
        if self.failed:
            return self.engine.begin_step(*args)
        self.failed = True
        return FailingTransaction(self.engine.begin_step(*args), self.where)


class FailingTransaction:
    def __init__(self, tx, where):
        self.tx, self.where = tx, where

    def execute(self, *args):
        self.maybe("execute")
        return self.tx.execute(*args)

    def commit(self, *args):
        self.maybe("commit")
        return self.tx.commit(*args)

    def rollback(self):
        self.tx.rollback()

    def maybe(self, where):
        if where == self.where:
            raise belaydb.StorageError("disk I/O error")


def check(tmp_path, where, swallow):
    clock = belaydb.ManualClock()
    app = belaydb.App(tmp_path / "t.db", clock=clock)
    with app.transaction() as tx:
        tx.execute("CREATE TABLE t (a)")
    calls = []

    @app.transaction_step()  # no retry: a storage error is not the step's failure
    def add(tx):
        calls.append(1)
        try:
            tx.execute("INSERT INTO t VALUES (1)")
        except swallow:
            pass
        return "added"

    @app.workflow()
    def wf():
        return add()

    app._engine_obj = FailsOnce(app._engine_obj, where)
    h = app.start(wf)
    app.run_worker(until_idle=True, poll_interval=0.01)
    assert h.history() == [] and h.status() in ("pending", "running")
    assert app.query("SELECT * FROM t").fetchall() == []
    clock.advance(31)
    app.run_worker(until_idle=True, poll_interval=0.01)
    assert h.result(timeout=0) == "added"
    assert len(calls) == 2
    assert app.query("SELECT * FROM t").fetchall() == [(1,)]


def test_storage_error_in_a_statement_is_not_a_failure_of_the_step(tmp_path):
    check(tmp_path, "execute", ())


def test_swallowed_storage_error_gives_the_run_up_all_the_same(tmp_path):
    check(tmp_path, "execute", BaseException)


def test_storage_error_at_commit(tmp_path):
    check(tmp_path, "commit", ())
