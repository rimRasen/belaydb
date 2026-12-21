import threading
import time

import belaydb

# lease_seconds: how long a run stays reserved for a worker that has vanished.
app = belaydb.App("quickstart.db", lease_seconds=2)


@app.step()
def slow_square(n: int) -> int:
    print(f"computing {n} * {n} ...", flush=True)
    time.sleep(1)
    return n * n


@app.workflow()
def sum_of_squares() -> int:
    total = 0
    for n in range(1, 9):
        total += slow_square(n)
    return total


# The same workflow_id again means the same run, not a second one.
run = app.start(sum_of_squares, workflow_id="squares-1")
threading.Thread(target=app.run_worker, daemon=True).start()
print("result:", run.result())
