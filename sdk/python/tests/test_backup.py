"""`belaydb backup` while workers run, and going on with the copy (docs/src/backup.md)."""

import contextlib
import sqlite3
import subprocess
import sys
import threading

import belaydb

BACKUP = [sys.executable, "-m", "belaydb", "backup"]


def define(app, calls):
    @app.step(name="pay")
    def pay():
        calls.append(belaydb.idempotency_key())

    @app.workflow(name="order")
    def order():
        pay()

    return order


def test_backup_during_work_and_going_on_with_it(tmp_path):
    db, copy = tmp_path / "app.db", tmp_path / "copy.db"
    calls, again, done, enough = [], [], [], threading.Event()
    backup = [*BACKUP, str(db), str(copy)]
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


def test_a_failed_backup_leaves_the_last_one(tmp_path):
    db, copy, missing = tmp_path / "app.db", tmp_path / "copy.db", tmp_path / "missing.db"
    with belaydb.App(db):
        subprocess.run([*BACKUP, str(db), str(copy)], check=True, timeout=60)
    before = copy.read_bytes()
    for args in ([str(db), str(copy)], [str(missing), str(copy), "--replace"]):
        assert subprocess.run([*BACKUP, *args], capture_output=True, timeout=60).returncode == 1
    assert copy.read_bytes() == before
    assert not missing.exists()
