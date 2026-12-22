"""G8 with real processes and the real clock: workers are killed while runs
sleep. Nobody wakes early, no sleep starts over, and every run finishes."""

import contextlib
import random
import sqlite3
import subprocess
import sys
import time

RUNS = 30
SLEEP = 1.5
PROGRAM = f"""
import sys, time, belaydb
app = belaydb.App(sys.argv[1], lease_seconds=0.4)

@app.step()
def now(what):
    return time.time()

@app.workflow(name="nap")
def nap():
    now("before")
    belaydb.sleep({SLEEP})
    now("after")

@app.step()
async def now_async(what):
    return time.time()

# Stored in another way than a plain sleep (`begin_sleep` and `park`).
@app.workflow(name="nap_async")
async def nap_async():
    await now_async("before")
    await belaydb.sleep_async({SLEEP})
    await now_async("after")

if len(sys.argv) > 2:
    for i in range({RUNS}):
        app.start([nap, nap_async][i % 2], workflow_id=f"nap-{{i:02}}")
app.run_worker(concurrency=8, poll_interval=0.01)
"""


def look(db):
    """(completed runs, all runs, run -> stored wake-up time in ms).

    Plain SQLite, so this process must not open the file with belaydb (A7).
    """
    while True:
        try:
            return _look(db)
        except sqlite3.OperationalError as e:
            # Windows: a killed process can keep the -shm file mapped for some
            # ms. The SQLite in belaydb copes with that, an older one in
            # Python doesn't.
            if getattr(e, "sqlite_errorname", "") != "SQLITE_IOERR_TRUNCATE":
                raise
            time.sleep(0.01)


def _look(db):
    with contextlib.closing(sqlite3.connect(db, timeout=10)) as c:
        completed, every = c.execute(
            "SELECT count(*) FILTER (WHERE status = 'completed'), count(*) FROM workflows"
        ).fetchone()
        deadlines = dict(c.execute("SELECT workflow_id, deadline_ms FROM waits"))
        ended = "SELECT workflow_id, payload FROM steps WHERE encoding = 'belaydb.sleep'"
        deadlines.update((run, int(at)) for run, at in c.execute(ended))
    return completed, every, deadlines


def test_g8_sleeps_survive_kills(tmp_path):
    seed = random.randrange(2**32)
    print(f"seed {seed}")
    rng = random.Random(seed)
    db = tmp_path / "s.db"
    command = [sys.executable, "-c", PROGRAM, str(db)]
    limit = time.monotonic() + 60
    worker = subprocess.Popen([*command, "start"])
    promised, killed_asleep, kills = {}, set(), 0
    try:
        while True:
            assert time.monotonic() < limit, "runs did not finish"
            time.sleep(0.02)
            try:
                if look(db)[1] == RUNS:
                    break
            except sqlite3.OperationalError as e:
                assert "no such table" in str(e)  # not created yet
        while look(db)[0] < RUNS:
            assert time.monotonic() < limit, "runs did not finish"
            # Longer than a start of Python takes, shorter than the sleep.
            time.sleep(rng.uniform(0.3, 0.9))
            if kills < 6:
                worker.kill()
                worker.wait()
                kills += 1
                killed_at = time.time() * 1000
                for run, wake in look(db)[2].items():
                    assert promised.setdefault(run, wake) == wake, f"{run} sleeps anew"
                    if wake > killed_at:
                        killed_asleep.add(run)
                worker = subprocess.Popen(command)
    finally:
        worker.kill()
        worker.wait()
    deadlines = look(db)[2]
    assert len(deadlines) == RUNS
    for run, wake in promised.items():
        assert deadlines[run] == wake, f"{run} sleeps anew"
    with contextlib.closing(sqlite3.connect(db)) as c:
        times = "SELECT workflow_id, idx, CAST(payload AS TEXT) FROM steps WHERE idx <> 1"
        at = {(run, i): float(value) * 1000 for run, i, value in c.execute(times)}
    for run, wake in deadlines.items():
        assert wake >= at[run, 0] + SLEEP * 1000 - 20, f"{run} was promised too little"
        assert at[run, 2] >= wake - 20, f"{run} woke early"
    # Else the kills showed nothing.
    assert killed_asleep, "no worker was killed while a run slept"
    print(f"{kills} kills, {len(killed_asleep)} runs asleep at one of them")
