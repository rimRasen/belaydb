"""Real-process crash recovery test for the Python SDK (G1, G3, G4, G5).

A child process (crash_worker.py) runs a worker on a temporary database. We
kill it (Popen.kill: SIGKILL / TerminateProcess) at random moments and start
it again until the run completes. Each step writes a line to a side-effect
log *before* returning, so the log shows every real execution.

Checks:
- the run completes with the expected result, and history() holds each
  step's expected result (G3: recorded outcomes survive crashes);
- G3: a step whose result was recorded before a kill never executed again
  after that kill (its line count in the log stops growing);
- G4: a step may appear more than once in the log only if it was not yet
  recorded when a process died;
- G5: after every kill, the rows that the transaction steps inserted are
  exactly those of the recorded steps.

Randomness is seeded; the seed is printed and included in every assertion
message. Reproduce with BELAYDB_CRASH_SEED=<seed>.
"""

from __future__ import annotations

import collections
import os
import random
import subprocess
import sys
import time
from pathlib import Path

import belaydb

WORKER = Path(__file__).with_name("crash_worker.py")
STEPS = ["s0", "s1", "s2", "s3", "s4"]
TRANSACTIONAL = ["s1", "s3"]
EXPECTED = ["o-1:s0", "o-1:s0:s1", "o-1:s0:s1:s2", "o-1:s0:s1:s2:s3", "o-1:s0:s1:s2:s3:s4"]
KILL_PHASE_SECONDS = 15.0
MAX_KILLS = 12
FINAL_WAIT_SECONDS = 15.0


def log_counts(log: Path) -> collections.Counter:
    if not log.exists():
        return collections.Counter()
    lines = log.read_text(encoding="utf-8").splitlines()
    return collections.Counter(line.split()[0] for line in lines if line.strip())


def recorded_steps(app: belaydb.App) -> dict:
    try:
        hist = app.handle("crash-run").history()
    except belaydb.NotFoundError:
        return {}
    return {r.name: r for r in hist if r.name in STEPS}


def status(app: belaydb.App) -> str | None:
    try:
        return app.handle("crash-run").status()
    except belaydb.NotFoundError:
        return None


def check_rows(app: belaydb.App, ctx: str) -> None:
    rows = [name for (name,) in app.query("SELECT name FROM rows ORDER BY name")]
    recorded = [name for name in sorted(recorded_steps(app)) if name in TRANSACTIONAL]
    assert rows == recorded, ctx


def spawn(db: Path, log: Path) -> subprocess.Popen:
    return subprocess.Popen(
        [sys.executable, str(WORKER), str(db), str(log)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def test_g3_g4_g5_crash_recovery_real_processes(tmp_path):
    seed = int(os.environ.get("BELAYDB_CRASH_SEED", random.randrange(2**32)))
    print(f"crash recovery seed: {seed}")
    rng = random.Random(seed)
    db = tmp_path / "crash.db"
    log = tmp_path / "effects.log"
    ctx = f"(seed {seed}; reproduce with BELAYDB_CRASH_SEED={seed})"

    # (recorded step names, log counts) taken after each kill, while no
    # worker process is alive.
    snapshots: list[tuple[set, collections.Counter]] = []
    kills = 0

    with belaydb.App(db) as observer:
        with observer.transaction() as tx:
            tx.execute("CREATE TABLE rows (name TEXT)")
        deadline = time.monotonic() + KILL_PHASE_SECONDS
        while kills < MAX_KILLS and time.monotonic() < deadline:
            proc = spawn(db, log)
            time.sleep(rng.uniform(0.1, 1.5))
            proc.kill()
            proc.wait(timeout=10)
            kills += 1
            check_rows(observer, f"after kill #{kills} {ctx}")
            snapshots.append((set(recorded_steps(observer)), log_counts(log)))
            if status(observer) == "completed":
                break

        if status(observer) != "completed":
            proc = spawn(db, log)
            try:
                end = time.monotonic() + FINAL_WAIT_SECONDS
                while time.monotonic() < end and status(observer) != "completed":
                    time.sleep(0.05)
            finally:
                proc.kill()
                proc.wait(timeout=10)

        repeated = sum(n - 1 for n in log_counts(log).values())
        print(f"kills: {kills}, steps run again: {repeated}")
        assert status(observer) == "completed", f"run did not complete {ctx}"
        assert observer.handle("crash-run").result(timeout=5) == EXPECTED, ctx

        check_rows(observer, ctx)
        recs = recorded_steps(observer)
        assert sorted(recs) == STEPS, ctx
        for name, value in zip(STEPS, EXPECTED, strict=True):
            assert recs[name].ok is True, ctx
            assert recs[name].value == value, f"{name} {ctx}"
        indices = [recs[name].index for name in STEPS]
        assert indices == sorted(indices), ctx

    final = log_counts(log)
    for name in STEPS:
        assert final[name] >= 1, f"{name} never executed {ctx}"

    # G3: once recorded, a step never executes again.
    for i, (recorded, counts) in enumerate(snapshots):
        for name in recorded:
            assert final[name] == counts[name], (
                f"{name} was recorded before kill #{i + 1} but executed again "
                f"afterwards ({counts[name]} -> {final[name]}) {ctx}"
            )

    # G4: duplicates only for steps that were unrecorded when a process died.
    # A step executes once per process at most before its record lands, so
    # every extra execution must be matched by a kill that happened while the
    # step was still unrecorded.
    for name in STEPS:
        unrecorded_kills = sum(1 for recorded, _ in snapshots if name not in recorded)
        assert final[name] <= 1 + unrecorded_kills, (
            f"{name} executed {final[name]} times with only {unrecorded_kills} "
            f"kills before it was recorded {ctx}"
        )
