"""`App.close` closes the file, whoever still refers to the App (API.md section 2)."""

from __future__ import annotations

import gc
import threading

import pytest

import belaydb


@pytest.fixture
def no_gc():
    """The garbage collector must not be what closes the file."""
    gc.collect()
    gc.disable()
    yield
    gc.enable()


def is_open(path):
    # SQLite deletes this file when the last connection closes.
    return path.with_name(path.name + "-wal").exists()


def test_close_closes_the_file_after_a_worker(tmp_path, no_gc):
    path = tmp_path / "c.db"
    app = belaydb.App(path)

    @app.step()
    def one():
        return 1

    @app.workflow()
    def sync(fail):
        one()
        if fail:
            raise ValueError("no")

    @app.workflow()
    async def with_loop():
        await belaydb.sleep_async(0)

    handles = [app.start(sync, False), app.start(sync, True), app.start(with_loop)]
    app.run_worker(until_idle=True)
    assert is_open(path)
    app.close()
    assert not is_open(path)
    app.close()  # twice is fine
    with pytest.raises(belaydb.BelayError, match="closed"):
        handles[0].status()
    with pytest.raises(belaydb.BelayError, match="closed"):
        app.run_worker(until_idle=True)


def test_a_running_worker_keeps_the_file_open_until_it_ends(tmp_path, no_gc):
    path = tmp_path / "c.db"
    app = belaydb.App(path)
    inside, go, stop = threading.Event(), threading.Event(), threading.Event()

    @app.step()
    def step():
        inside.set()
        assert go.wait(20)
        return 7

    @app.workflow()
    def flow():
        return step()

    app.start(flow, workflow_id="a")
    worker = threading.Thread(target=app.run_worker, kwargs={"stop": stop})
    worker.start()
    try:
        assert inside.wait(10)
        app.close()
        assert is_open(path)
    finally:
        stop.set()
        go.set()
        worker.join()
    assert not is_open(path)
    with belaydb.App(path) as again:  # what the step returned was still recorded
        assert [s.value for s in again.handle("a").history()] == [7]
