"""Writes `v0.1.0.sqlite3` with the belaydb 0.1.0 published on PyPI, for
`test_upgrade.py`:

    python make_v0_1_0.py v0.1.0.sqlite3 make
    python make_v0_1_0.py v0.1.0.sqlite3 crash    # dies while holding a run
    python make_v0_1_0.py v0.1.0.sqlite3 last

The test imports `define` from here, so that the new version continues the
runs with the same code.
"""

import asyncio
import os
import sys

import belaydb

START_MS = 1_767_225_600_000


def define(app, *, network_works, dies):
    """The workflows, by name."""

    @app.step(name="add")
    def add(a, b):
        return a + b

    @app.step(name="flaky", retry=belaydb.Retry(5, initial_backoff=3600, max_backoff=3600))
    def flaky():
        if not network_works:
            raise ConnectionError("down")
        return "up"

    @app.step(name="die")
    def die():
        if dies:
            os._exit(9)
        return "alive"

    @app.step(name="add_async")
    async def add_async(a, b):
        return a + b

    @app.workflow(name="sum")
    def total(n):
        return add(add(n, 1), 2)

    @app.workflow(name="nap")
    def nap(n):
        x = add(n, 1)
        belaydb.sleep(3600)
        return add(x, 10)

    @app.workflow(name="retrying")
    def retrying():
        return [add(1, 1), flaky()]

    @app.workflow(name="failing")
    def failing():
        raise ValueError("no")

    @app.workflow(name="branches")
    async def branches():
        async def one(n):
            x = await add_async(n, n)
            await belaydb.sleep_async(3600)
            return x

        return await asyncio.gather(one(1), one(2))

    @app.workflow(name="held")
    def held():
        return [add(5, 5), die()]

    return {
        "sum": total,
        "nap": nap,
        "retrying": retrying,
        "failing": failing,
        "branches": branches,
        "held": held,
    }


def main(db, mode):
    assert belaydb.version() == "0.1.0"
    app = belaydb.App(db, clock=belaydb.ManualClock(START_MS))
    w = define(app, network_works=False, dies=True)
    if mode == "make":
        app.start(w["sum"], 4, workflow_id="done")
        app.start(w["nap"], 1, workflow_id="napping")
        app.start(w["retrying"], workflow_id="retrying")
        app.start(w["failing"], workflow_id="failed")
        app.start(w["branches"], workflow_id="branches")
        app.start(w["sum"], 1, workflow_id="cancelled").cancel()
        app.run_worker(until_idle=True, poll_interval=0.01)
    elif mode == "crash":
        app.start(w["held"], workflow_id="held")
        app.run_worker(until_idle=True)
    elif mode == "last":
        app.start(w["sum"], 7, workflow_id="ready")
        app.close()


if __name__ == "__main__":
    main(*sys.argv[1:])
