"""Measure what a Litestream backup of a belaydb database is worth.

    python scripts/check_litestream.py /path/to/litestream [seconds] [bytes per run]

Linux or macOS, with `belaydb` installed. Not part of CI: it needs the Litestream
binary. It kills an application and Litestream at the same moment, as if the
machine were gone, restores, and compares with what the application had
confirmed. Then it goes on with the restored file and the same replica, and
loses the machine again. At last it stops both in order: nothing may be missing.
Results are in docs/src/correctness-durability.md (DECISIONS D204).
"""

import contextlib
import os
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time

APP = """
import sys, belaydb
db, log, first, pad = sys.argv[1], open(sys.argv[2], "a", buffering=1), int(sys.argv[3]), int(sys.argv[4])
app = belaydb.App(db)

@app.step()
def pay(n):
    log.write(f"pay {belaydb.idempotency_key()}\\n")

@app.workflow()
def order(n, pad):
    pay(n)

while True:
    app.start(order, first, "x" * pad, workflow_id=f"o{first:08}")
    app.run_worker(until_idle=True, poll_interval=0.001)
    log.write(f"done o{first:08}\\n")
    first += 1
"""


def lines(path: str, what: str) -> list[str]:
    with open(path) as f:
        return [line.split()[1] for line in f if line.startswith(what) and line.endswith("\n")]


def main() -> None:
    litestream = sys.argv[1]
    seconds = float(sys.argv[2]) if len(sys.argv) > 2 else 6
    pad = sys.argv[3] if len(sys.argv) > 3 else "0"
    # Not in /tmp, which is often in memory and small.
    with tempfile.TemporaryDirectory(dir=os.path.expanduser("~")) as d:
        db, replica = f"{d}/app.db", f"file://{d}/replica"
        earlier: set[str] = set()
        for number, end in enumerate(["killed", "killed", "stopped in order"]):
            log = f"{d}/log{number}"
            first = str(number * 1_000_000)
            app = subprocess.Popen([sys.executable, "-c", APP, db, log, first, pad])
            time.sleep(0.5)
            with open(f"{d}/litestream.log", "a") as out:
                copier = subprocess.Popen([litestream, "replicate", db, replica], stderr=out, stdout=out)
            time.sleep(seconds)
            app.kill()
            copier.send_signal(signal.SIGKILL if end == "killed" else signal.SIGTERM)
            app.wait(), copier.wait()

            for file in (db, f"{db}-wal", f"{db}-shm"):
                with contextlib.suppress(FileNotFoundError):
                    os.remove(file)
            restore = [litestream, "restore", "-if-db-not-exists", "-integrity-check", "full"]
            subprocess.run([*restore, "-o", db, replica], check=True, capture_output=True)
            with contextlib.closing(sqlite3.connect(db)) as c:
                stored = {r[0] for r in c.execute("SELECT id FROM workflows WHERE status = 'completed'")}
            confirmed = lines(log, "done")
            lost = [run for run in confirmed if run not in stored]
            assert not lost or confirmed[-len(lost):] == lost, "a hole in the middle"
            assert earlier <= stored, "runs of an earlier life are missing"
            assert end == "killed" or not lost, "lost runs although both were stopped in order"
            earlier = stored
            print(f"{end}: {len(confirmed)} runs confirmed, the newest {len(lost)} missing "
                  f"({seconds * len(lost) / max(1, len(confirmed)):.1f} s)")


if __name__ == "__main__":
    main()
