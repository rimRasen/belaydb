"""Writes `v0.2.0.sqlite3` with the belaydb 0.2.0 published on PyPI, for
`test_upgrade_v0_2_0.py`:

    python make_v0_2_0.py v0.2.0.sqlite3 make
    python make_v0_2_0.py v0.2.0.sqlite3 crash    # dies while holding a run
    python make_v0_2_0.py v0.2.0.sqlite3 last

The test imports `define` from here, so that the new version continues the
runs with the same code. It covers what 0.2.0 added; `make_v0_1_0.py` has the rest.
"""

import asyncio
import os
import sys

import belaydb

START_MS = 1_767_225_600_000


def define(app, *, network_works, dies, new=False):
    """The workflows, by name. `new`: with calls that only the new version has."""

    @app.step(name="add")
    def add(a, b):
        return a + b

    @app.step(name="flaky", retry=belaydb.Retry(5, initial_backoff=3600, max_backoff=3600))
    def flaky():
        if not network_works:
            raise ConnectionError(belaydb.idempotency_key())
        return belaydb.idempotency_key()

    @app.step(name="die")
    def die():
        if dies:
            os._exit(9)
        return "alive"

    @app.transaction_step(name="book")
    def book(tx, amount):
        tx.execute("INSERT INTO bookings (amount) VALUES (?)", (amount,))
        return amount

    @app.workflow(name="ship")
    def ship(order):
        return [book(order), belaydb.recv("go")]

    @app.workflow(name="order")
    def order(n):
        child = belaydb.start_child(ship, n)
        return [add(n, 1), child.result()]

    @app.workflow(name="limited")
    def limited(n):
        return belaydb.recv("go", timeout=7200)

    @app.workflow(name="timeout")
    def timeout():
        try:
            return belaydb.recv("never", timeout=3600)
        except belaydb.WaitTimeoutError:
            return "nothing came"

    @app.workflow(name="retrying")
    def retrying():
        return flaky()

    @app.workflow(name="held")
    def held():
        return [book(1000), die()]

    @app.workflow(name="branches")
    async def branches():
        async def one(topic):
            await belaydb.sleep_async(1800)
            return await belaydb.recv_async(topic)

        return await asyncio.gather(one("a"), one("b"))

    @app.workflow(name="loop")
    def loop(n, total=0):
        total += add(n, 0)
        belaydb.sleep(3600)
        if new and n < 3:
            belaydb.continue_as_new(n + 1, total=total)
        return total

    return {f.__name__: f for f in (ship, order, limited, timeout, retrying, held, branches, loop)}


def main(db, mode):
    assert belaydb.version() == "0.2.0"
    app = belaydb.App(db, clock=belaydb.ManualClock(START_MS))
    w = define(app, network_works=False, dies=True)
    if mode == "make":
        with app.transaction() as tx:
            tx.execute("CREATE TABLE bookings (amount INTEGER NOT NULL) STRICT")
        app.queue("one", max_running=1, rate=(2, 3600))
        app.start(w["order"], 7, workflow_id="order")
        for n in range(3):
            app.start(w["limited"], n, workflow_id=f"limited-{n}", queue="one")
        for name in ("timeout", "retrying", "branches"):
            app.start(w[name], workflow_id=name)
        app.start(w["loop"], 1, workflow_id="loop")
        app.handle("branches").send("early", topic="b", idempotency_key="k")
        app.run_worker(until_idle=True, poll_interval=0.01)
    elif mode == "crash":
        app.start(w["held"], workflow_id="held")
        app.run_worker(until_idle=True)
    elif mode == "last":
        app.start(w["order"], 9, workflow_id="ready")
        app.close()


if __name__ == "__main__":
    main(*sys.argv[1:])
