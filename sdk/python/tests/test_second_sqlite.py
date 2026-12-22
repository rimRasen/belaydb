"""G1, G11: Python's own copy of SQLite opens the file in the same process
(assumption A7, D160, D161).

Without protection it empties the engine's index and deletes its log, on Linux
and macOS. On Linux belaydb prevents that with locks the other copy can see.
On macOS it only notices the deleted log, and must then refuse to go on. On
Windows an open file can't be deleted, and nothing happens.

Each case runs in a process of its own: the damage belongs to the process.
"""

from __future__ import annotations

import os
import subprocess
import sys

import pytest

import belaydb

UNIX = os.name == "posix"
MAC = sys.platform == "darwin"

HEAD = """
import os, sqlite3, subprocess, sys, threading, time
import belaydb

db = sys.argv[1]
app = belaydb.App(db)

@app.workflow(name="wf")
def wf(n):
    return n

def read_with_python():
    con = sqlite3.connect(db)
    con.execute("SELECT count(*) FROM workflows").fetchone()
    con.close()

# What is left of the danger on Linux: someone else deletes the file.
def delete_log():
    code = (
        "import sqlite3, sys\\n"
        "sqlite3.connect(sys.argv[1]).execute('PRAGMA wal_checkpoint(TRUNCATE)')"
    )
    subprocess.run([sys.executable, "-c", code, db], check=True)
    os.unlink(db + "-wal")
    os.unlink(db + "-shm")

def refused(call):
    try:
        call()
    except belaydb.DatabaseReplacedError as e:
        assert isinstance(e, belaydb.StorageError) and e.retryable is False
        return True
    return False
"""


def run(db, body):
    out = subprocess.run(
        [sys.executable, "-c", HEAD + body, str(db)], capture_output=True, text=True, timeout=60
    )
    return out.returncode, out.stdout.split(), out.stderr


def ids(db):
    code = (
        "import sqlite3, sys\n"
        "for r in sqlite3.connect(sys.argv[1]).execute('SELECT id FROM workflows'): print(r[0])"
    )
    out = subprocess.run([sys.executable, "-c", code, str(db)], capture_output=True, text=True)
    assert out.returncode == 0, out.stderr
    return set(out.stdout.split())


def test_g1_every_acknowledged_start_survives_a_crash(tmp_path):
    db = tmp_path / "a.db"
    code, acked, err = run(
        db,
        """
def start(i):
    app.start(wf, i, workflow_id=f"r{i}")
    print(f"r{i}", flush=True)

for i in range(20):
    start(i)
read_with_python()
for i in range(20, 40):
    try:
        start(i)
    except belaydb.DatabaseReplacedError:
        pass
os._exit(9)
""",
    )
    assert code == 9, err
    assert len(acked) == (20 if MAC else 40)
    assert set(acked) <= ids(db)


@pytest.mark.skipif(MAC, reason="not protected there, see docs/src/python.md")
def test_g1_two_busy_processes_and_a_foreign_reader_do_no_damage(tmp_path):
    """Without the lock around writes, about nine of ten files were damaged."""
    body = """
def go(k):
    for i in range(10**9):
        app.start(wf, i, workflow_id=f"{os.getpid()}-{k}-{i}")

for k in range(4):
    threading.Thread(target=go, args=(k,), daemon=True).start()
end = time.monotonic() + 0.5
while time.monotonic() < end:
    read_with_python()
os._exit(9)
"""
    args = [sys.executable, "-c", HEAD + body]
    dbs = [tmp_path / f"{n}.db" for n in range(3)]
    for db in dbs:
        # Creating one file from two processes at once is another matter
        # (PROGRESS.md: "busy").
        belaydb.App(db).close()
    procs = [
        subprocess.Popen([*args, str(db)], stderr=subprocess.PIPE, text=True)
        for db in dbs
        for _ in range(2)
    ]
    for p in procs:
        err = p.communicate(timeout=60)[1]
        assert p.returncode == 9, err
    code = (
        "import sqlite3, sys\n"
        "print(sqlite3.connect(sys.argv[1]).execute('PRAGMA integrity_check').fetchone()[0])"
    )
    for db in dbs:
        out = subprocess.run([sys.executable, "-c", code, str(db)], capture_output=True, text=True)
        assert out.stdout.strip() == "ok", out.stdout + out.stderr


@pytest.mark.skipif(not UNIX, reason="Windows does not let anyone delete an open file")
def test_g11_every_kind_of_call_is_refused(tmp_path):
    code, out, err = run(
        tmp_path / "a.db",
        """
h = app.start(wf, 1, workflow_id="r")
delete_log()
assert refused(lambda: app.start(wf, 2))
assert refused(h.status)
assert refused(lambda: h.result(timeout=5))
assert refused(h.cancel)
assert refused(lambda: belaydb.App(db))  # the old App is still open
print("ok")
""",
    )
    assert (code, out) == (0, ["ok"]), err


@pytest.mark.skipif(not UNIX, reason="Windows does not let anyone delete an open file")
def test_g11_a_worker_ends_with_the_error(tmp_path):
    """It would otherwise go on asking for ever and never run anything."""
    code, out, err = run(
        tmp_path / "a.db",
        """
@app.workflow(name="reads")
def reads():
    delete_log()
    return 1

app.start(reads, workflow_id="r")
assert refused(lambda: app.run_worker(poll_interval=0.01))
print("ok")
""",
    )
    assert (code, out) == (0, ["ok"]), err


@pytest.mark.skipif(not UNIX, reason="Windows does not let anyone delete an open file")
def test_g1_goes_on_after_opening_the_file_again(tmp_path):
    code, out, err = run(
        tmp_path / "a.db",
        """
app.start(wf, 7, workflow_id="r")
delete_log()
assert refused(lambda: app.start(wf, 8, workflow_id="s"))
app.close()

app = belaydb.App(db)
app.workflow(name="wf")(lambda n: n)
app.run_worker(until_idle=True, poll_interval=0.01)
print(app.handle("r").result(timeout=0))
""",
    )
    assert (code, out) == (0, ["7"]), err
