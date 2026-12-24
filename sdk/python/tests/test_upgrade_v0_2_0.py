"""A database written by the released 0.2.0 is upgraded, and every run in it
continues where it was, with what 0.2.0 added: messages, children, queues,
transaction steps, waits in parallel branches.

`data/v0.2.0.sqlite3` was made with the package on PyPI, see
`data/make_v0_2_0.py`. `test_upgrade.py` does the same for 0.1.0.
"""

from __future__ import annotations

import importlib.util
import json
import shutil
import subprocess
import sys
from pathlib import Path

import belaydb

DATA = Path(__file__).parent / "data"
spec = importlib.util.spec_from_file_location("make_v0_2_0", DATA / "make_v0_2_0.py")
make = importlib.util.module_from_spec(spec)
spec.loader.exec_module(make)

READ = """
import json, sqlite3, sys
con = sqlite3.connect(sys.argv[1])
print(json.dumps([[str(x) for x in r] for r in con.execute(sys.argv[2])]))
"""


def rows(db, sql):
    """In a process of its own, see `test_upgrade.py`."""
    out = subprocess.run([sys.executable, "-c", READ, str(db), sql], capture_output=True, check=True)
    return [tuple(r) for r in json.loads(out.stdout)]


STEPS = "SELECT workflow_id, branch, idx, name, outcome, payload FROM steps ORDER BY 1, 2, 3"
BOOKINGS = "SELECT amount FROM bookings ORDER BY 1"


def test_every_run_of_0_2_0_continues(tmp_path):
    db = tmp_path / "old.db"
    shutil.copyfile(DATA / "v0.2.0.sqlite3", db)
    assert rows(db, "PRAGMA user_version") == [("9",)]
    before = rows(db, STEPS)
    assert rows(db, BOOKINGS) == [("7",), ("1000",)]

    clock = belaydb.ManualClock(make.START_MS)
    with belaydb.App(db, clock=clock) as app:
        make.define(app, network_works=True, dies=False, new=True)

        def drain(seconds=0):
            clock.advance(seconds)
            app.run_worker(until_idle=True, poll_interval=0.01)

        def status(run):
            return app.handle(run).status()

        def result(run):
            return app.handle(run).result(timeout=0)

        assert rows(db, STEPS) == before  # opening it changes no history
        # A key that 0.2.0 has seen still counts.
        again = app.handle("branches").send("twice", topic="b", idempotency_key="k")
        assert again is False
        drain()
        assert rows(db, BOOKINGS) == [("7",), ("9",), ("1000",)]
        for run in ("order/0", "ready/0", "limited-0", "limited-1"):
            app.handle(run).send(run, topic="go")
        drain()
        assert result("order") == [8, [7, "order/0"]]
        assert result("ready") == [10, [9, "ready/0"]]
        assert (result("limited-0"), result("limited-1")) == ("limited-0", "limited-1")
        # The third may only start an hour after the first (G12).
        app.handle("limited-2").send("now", topic="go")
        drain()
        assert status("limited-2") == "pending"

        # The process that died booked, and its lease is respected.
        assert status("held") == "pending"
        drain(31)
        assert result("held") == [1000, "alive"]

        drain(1800)
        assert status("branches") == "pending"
        app.handle("branches").send("late", topic="a")
        drain()
        assert result("branches") == ["late", "early"]

        assert (status("timeout"), status("retrying")) == ("pending", "pending")
        drain(1800)
        assert result("timeout") == "nothing came"
        assert result("limited-2") == "now"
        # The step that failed in 0.2.0 has the same idempotency key now (G4).
        assert result("retrying") == "8:retrying:0"

        # A run that began in 0.2.0 can go on in fresh rounds.
        assert status("loop") == "pending"
        drain(3600)
        drain(3600)
        assert result("loop") == 6

    # Nothing was executed again.
    after = set(rows(db, STEPS))
    assert {s for s in before if s[0] != "loop"} <= after
    assert rows(db, BOOKINGS) == [("7",), ("9",), ("1000",)]
    assert rows(db, "SELECT round FROM workflows WHERE id = 'loop'") == [("3",)]
    assert rows(db, "PRAGMA integrity_check") == [("ok",)]
    assert rows(db, "PRAGMA foreign_key_check") == []
