"""G18 with real processes and the real clock: workers are killed while steps say
"not yet". No step is executed before the time it asked for, the time it has
been waiting never starts over, and every run finishes."""

import contextlib
import random
import sqlite3
import subprocess
import sys
import time

from test_sleep_crash import look as look_up

RUNS = 20
AFTER = 0.3
WAIT = 3.0
PROGRAM = f"""
import os, sys, time, belaydb
app = belaydb.App(sys.argv[1], lease_seconds=0.4)
log = os.open(sys.argv[1] + ".log", os.O_WRONLY | os.O_CREAT | os.O_APPEND)

def look(run, begin):
    now = time.time()
    os.write(log, f"{{run}} {{now}}\\n".encode())  # one write: a kill can't cut it in two
    if now < begin + {WAIT}:
        raise belaydb.NotYet({AFTER}, timeout=60)
    return now

@app.step()
def look_sync(run, begin):
    return look(run, begin)

@app.step()
async def look_async(run, begin):
    return look(run, begin)

@app.workflow(name="sync")
def sync(run, begin):
    return look_sync(run, begin)

@app.workflow(name="async")
async def async_(run, begin):
    return await look_async(run, begin)

if len(sys.argv) > 2:
    for i in range({RUNS}):
        run = f"look-{{i:02}}"
        app.start([sync, async_][i % 2], run, time.time(), workflow_id=run)
app.run_worker(concurrency=8, poll_interval=0.01)
"""


def test_g18_steps_that_say_not_yet_survive_kills(tmp_path):
    seed = random.randrange(2**32)
    print(f"seed {seed}")
    rng = random.Random(seed)
    db = tmp_path / "n.db"
    command = [sys.executable, "-c", PROGRAM, str(db)]
    limit = time.monotonic() + 60
    worker = subprocess.Popen([*command, "start"])
    since, promised, waiting_at_kill, kills = {}, [], 0, 0
    try:
        while True:
            assert time.monotonic() < limit, "runs did not start"
            time.sleep(0.02)
            try:
                if look_up(db)[1] == RUNS:
                    break
            except sqlite3.OperationalError as e:
                assert "no such table" in str(e)  # not created yet
        while look_up(db)[0] < RUNS:
            assert time.monotonic() < limit, "runs did not finish"
            time.sleep(rng.uniform(0.3, 0.7))
            if kills < 6:
                worker.kill()
                worker.wait()
                kills += 1
                with contextlib.closing(sqlite3.connect(db, timeout=10)) as c:
                    waits = c.execute(
                        "SELECT workflow_id, deadline_ms, attempts, since_ms FROM waits"
                    ).fetchall()
                killed_at = time.time() * 1000
                for run, until, attempts, first in waits:
                    assert since.setdefault(run, first) == first, f"{run} waits anew"
                    assert attempts >= 1
                    promised.append((run, killed_at, until))
                    waiting_at_kill += until > killed_at
                worker = subprocess.Popen(command)
    finally:
        worker.kill()
        worker.wait()
    looks = [line.split() for line in (tmp_path / "n.db.log").read_text().splitlines()]
    for run, killed_at, until in promised:
        early = [t for r, t in looks if r == run and killed_at < float(t) * 1000 < until - 20]
        assert not early, f"{run} looked early: {early}, promised {until}"
    # Else the kills showed nothing.
    assert waiting_at_kill, "no worker was killed while a step waited"
    assert len(since) > RUNS / 2
    print(f"{kills} kills, {waiting_at_kill} waits cut by one, {len(looks)} looks")
