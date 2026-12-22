"""The backup script of docs/src/backup.md, taken from the guide itself."""

import contextlib
import pathlib
import re
import sqlite3
import subprocess
import sys
import threading

import pytest

import belaydb

GUIDE = pathlib.Path(__file__).parents[3] / "docs" / "src" / "backup.md"


@pytest.fixture
def script(tmp_path):
    if not GUIDE.exists():
        pytest.skip("needs the repository")
    [code] = re.findall(r"```python title=backup.py\n(.*?)```", GUIDE.read_text("utf-8"), re.S)
    path = tmp_path / "backup.py"
    path.write_text(code, "utf-8")
    return path


def define(app, calls):
    @app.step(name="pay")
    def pay():
        calls.append(belaydb.idempotency_key())

    @app.workflow(name="order")
    def order():
        pay()

    return order


def test_backup_during_work_and_going_on_with_it(tmp_path, script):
    db, copy = tmp_path / "app.db", tmp_path / "copy.db"
    calls, again, done, enough = [], [], [], threading.Event()
    backup = [sys.executable, str(script), str(db), str(copy)]
    with belaydb.App(db) as app:
        order = define(app, calls)

        def work():
            while not enough.is_set():
                run = f"o{len(done):05}"
                app.start(order, workflow_id=run)
                app.run_worker(until_idle=True, poll_interval=0.001)
                done.append(run)

        thread = threading.Thread(target=work)
        thread.start()
        try:
            while len(done) < 20:
                enough.wait(0.01)
            before = len(done)
            subprocess.run(backup, check=True, timeout=60)
            at_most = len(done) + 1
            while len(done) < at_most + 5:
                enough.wait(0.01)
        finally:
            enough.set()
            thread.join()
    with contextlib.closing(sqlite3.connect(copy)) as c:
        assert c.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        completed = "SELECT count(*) FROM workflows WHERE status = 'completed'"
        [stored] = c.execute(completed).fetchone()
    assert before <= stored <= at_most

    # The runs that are missing start again, with the keys they had before.
    with belaydb.App(copy) as app:
        order = define(app, again)
        for run in done:
            app.start(order, workflow_id=run)
        app.run_worker(until_idle=True, poll_interval=0.001)
        assert all(app.handle(run).status() == "completed" for run in done[stored + 1 :])
    assert again
    assert set(again) <= set(calls)


def test_backup_replaces_the_last_one_only_when_complete(tmp_path, script):
    copy = tmp_path / "copy.db"
    copy.write_text("the last good one")
    missing = [sys.executable, str(script), str(tmp_path / "missing.db"), str(copy)]
    assert subprocess.run(missing, capture_output=True, timeout=60).returncode != 0
    assert copy.read_text() == "the last good one"
    assert not (tmp_path / "missing.db").exists()
