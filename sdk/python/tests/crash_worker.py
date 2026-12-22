"""Worker process for test_crash_recovery.py (not a test module).

Usage: python crash_worker.py DB_PATH LOG_PATH

Starts (idempotently) the run "crash-run" of the workflow below and runs a
worker forever. The parent kills this process at random moments.

Each step appends "<step> <pid>" to LOG_PATH, flushed and fsynced, *before*
returning: it stands for an external side effect that has happened even if
the process dies before the engine records the step's result.

s1 and s3 are transaction steps (G5): they also insert a row into the table
`rows`, before that effect. The parent creates the table.
"""

from __future__ import annotations

import os
import sys
import time

import belaydb

DB_PATH, LOG_PATH = sys.argv[1], sys.argv[2]
SLEEP_SECONDS = 0.3
# Time between a step's effect and its return: a kill in here is the case G4 is
# about. It also makes the run long enough to be killed several times.
STEP_SECONDS = 0.15
WORKFLOW_ID = "crash-run"

# A short lease so a killed worker's run is reclaimed quickly by the next one.
app = belaydb.App(DB_PATH, lease_seconds=1.0)


def effect(step: str) -> None:
    with open(LOG_PATH, "a", encoding="utf-8") as f:
        f.write(f"{step} {os.getpid()}\n")
        f.flush()
        os.fsync(f.fileno())
    time.sleep(STEP_SECONDS)


@app.step(name="s0")
def s0(order: str) -> str:
    effect("s0")
    return order + ":s0"


@app.transaction_step(name="s1")
def s1(tx: belaydb.Transaction, prev: str) -> str:
    tx.execute("INSERT INTO rows VALUES ('s1')")
    effect("s1")
    return prev + ":s1"


@app.step(name="s2")
def s2(prev: str) -> str:
    effect("s2")
    return prev + ":s2"


@app.transaction_step(name="s3")
def s3(tx: belaydb.Transaction, prev: str) -> str:
    tx.execute("INSERT INTO rows VALUES ('s3')")
    effect("s3")
    return prev + ":s3"


@app.step(name="s4")
def s4(prev: str) -> str:
    effect("s4")
    return prev + ":s4"


@app.workflow(name="crash_flow")
def crash_flow(order: str) -> list:
    r0 = s0(order)
    belaydb.sleep(SLEEP_SECONDS)
    r1 = s1(r0)
    belaydb.sleep(SLEEP_SECONDS)
    r2 = s2(r1)
    belaydb.sleep(SLEEP_SECONDS)
    r3 = s3(r2)
    belaydb.sleep(SLEEP_SECONDS)
    r4 = s4(r3)
    return [r0, r1, r2, r3, r4]


if __name__ == "__main__":
    app.start(crash_flow, "o-1", workflow_id=WORKFLOW_ID)
    app.run_worker(poll_interval=0.05)
