"""A database written by the released 0.1.0 is upgraded, and every run in it
continues where it was.

`data/v0.1.0.sqlite3` was made with the package on PyPI, see
`data/make_v0_1_0.py`.
"""

from __future__ import annotations

import importlib.util
import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

import belaydb

DATA = Path(__file__).parent / "data"
spec = importlib.util.spec_from_file_location("make_v0_1_0", DATA / "make_v0_1_0.py")
make = importlib.util.module_from_spec(spec)
spec.loader.exec_module(make)


@pytest.fixture
def db(tmp_path):
    path = tmp_path / "old.db"
    shutil.copyfile(DATA / "v0.1.0.sqlite3", path)
    return path


READ = """
import json, sqlite3, sys
con = sqlite3.connect(sys.argv[1])
print(json.dumps([[str(x) for x in r] for r in con.execute(sys.argv[2])]))
"""


def rows(db, sql):
    """Read in a process of its own. Opened here, Python's copy of SQLite would
    delete the engine's write-ahead log on Linux and macOS (assumption A7)."""
    out = subprocess.run([sys.executable, "-c", READ, str(db), sql], capture_output=True, check=True)
    return [tuple(r) for r in json.loads(out.stdout)]


STEPS = "SELECT workflow_id, branch, idx, name, outcome, payload FROM steps ORDER BY 1, 2, 3"


def test_every_run_of_0_1_0_continues(db):
    assert rows(db, "PRAGMA user_version") == [("5",)]
    before = rows(db, STEPS)
    assert len(before) >= 7

    clock = belaydb.ManualClock(make.START_MS)
    app = belaydb.App(db, clock=clock)
    w = make.define(app, network_works=True, dies=False)

    def drain():
        app.run_worker(until_idle=True, poll_interval=0.01)

    def status():
        ids = ["done", "failed", "cancelled", "ready", "held", "napping", "retrying", "branches"]
        return {i: app.handle(i).status() for i in ids}

    finished = {"done": "completed", "failed": "failed", "cancelled": "cancelled"}
    waiting = {"napping": "pending", "retrying": "pending", "branches": "pending"}
    assert status() == {**finished, "ready": "pending", "held": "pending", **waiting}
    assert rows(db, STEPS) == before

    # New calls work on old runs.
    app.queue("q", max_running=1)
    assert app.handle("napping").send("hello") is True
    app.start(w["sum"], 1, workflow_id="queued", queue="q")

    # The lease of the process that died is still respected.
    drain()
    assert status() == {**finished, "ready": "completed", "held": "pending", **waiting}
    clock.advance(31)
    drain()
    assert status() == {**finished, "ready": "completed", "held": "completed", **waiting}
    clock.advance(3600)
    drain()
    # Its two parallel sleeps run one after the other (API.md section 7).
    assert app.handle("branches").status() == "pending"
    clock.advance(3600)
    drain()

    results = {
        "done": 7,
        "ready": 10,
        "held": [10, "alive"],
        "napping": 12,
        "retrying": [2, "up"],
        "branches": [2, 4],
        "queued": 4,
    }
    assert {i: app.handle(i).result(timeout=0) for i in results} == results
    with pytest.raises(belaydb.WorkflowFailedError, match="no"):
        app.handle("failed").result(timeout=0)
    # Nothing was executed again: the old steps are untouched.
    assert set(before) <= set(rows(db, STEPS))
    assert rows(db, "PRAGMA integrity_check") == [("ok",)]
    assert rows(db, "PRAGMA foreign_key_check") == []
