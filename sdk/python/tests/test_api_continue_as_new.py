"""Going on in a fresh round (API.md section 20, G17)."""

from __future__ import annotations

import asyncio
import json
import pathlib
import subprocess
import sys
import textwrap

import pytest

import belaydb


@pytest.fixture
def clock():
    return belaydb.ManualClock()


@pytest.fixture
def app(tmp_path, clock):
    with belaydb.App(tmp_path / "wf.db", clock=clock) as app:
        yield app


def drain(app):
    app.run_worker(until_idle=True, poll_interval=0.01)


def test_g17_each_round_starts_with_its_arguments_and_no_history(app, clock):
    seen = []

    @app.step("work")
    def work(n):
        seen.append((n, belaydb.idempotency_key()))
        return n

    @app.workflow()
    def loop(n, *, total=0):
        total += work(n)
        belaydb.sleep(1)
        if n < 4:
            try:
                belaydb.continue_as_new(n + 1, total=total)
            except Exception:
                seen.append("caught")
            seen.append("went on")
        return total

    handle = app.start(loop, 1, workflow_id="w")
    for _ in range(4):
        drain(app)
        clock.advance(1)
    drain(app)
    assert handle.result(timeout=0) == 10
    assert [n for n, _ in seen] == [1, 2, 3, 4]
    assert len({key for _, key in seen}) == 4  # another key in every round
    assert [s.name for s in handle.history()] == ["work", "belaydb.sleep"]
    # The first arguments still name this run; no InputMismatchWarning.
    app.start(loop, 1, workflow_id="w")
    with pytest.warns(belaydb.InputMismatchWarning):
        app.start(loop, 4, workflow_id="w")


def test_g9_g13_messages_and_the_waiting_parent_stay(app):
    @app.workflow()
    def child(got):
        got = [*got, belaydb.recv()]
        if len(got) < 3:
            belaydb.continue_as_new(got)
        return got

    @app.workflow()
    def parent():
        return belaydb.start_child(child, []).result()

    handle = app.start(parent, workflow_id="p")
    drain(app)
    for n in range(3):
        app.send("p/0", n)
    drain(app)
    assert handle.result(timeout=0) == [0, 1, 2]


def test_async_with_finished_branches(app):
    @app.step()
    async def work(n):
        return n

    @app.workflow()
    async def loop(n):
        values = await asyncio.gather(work(n), work(n + 1))
        if n < 3:
            belaydb.continue_as_new(n + 1)
        return values

    handle = app.start(loop, 1)
    drain(app)
    assert handle.result(timeout=0) == [3, 4]


def test_not_while_a_branch_is_unfinished_nor_inside_one(app):
    # `again` ends the run if the call is wrongly allowed: a test that fails,
    # not one that never ends.
    async def inside():
        belaydb.continue_as_new(again=True)

    @app.workflow()
    async def leftover(again=False):
        if again:
            return
        task = asyncio.create_task(asyncio.sleep(60))
        await asyncio.sleep(0)
        try:
            belaydb.continue_as_new(again=True)
        finally:
            task.cancel()

    @app.workflow()
    async def branch(again=False):
        if again:
            return
        await asyncio.gather(inside())

    for workflow in (leftover, branch):
        handle = app.start(workflow)
        drain(app)
        with pytest.raises(belaydb.WorkflowFailedError, match="parallel branch"):
            handle.result(timeout=0)


def test_only_in_the_workflow_itself(app):
    @app.step()
    def step():
        belaydb.continue_as_new(again=True)

    @app.workflow()
    def loop(again=False):
        if not again:
            step()

    with pytest.raises(belaydb.NotInWorkflowError):
        belaydb.continue_as_new()
    handle = app.start(loop)
    drain(app)
    with pytest.raises(belaydb.WorkflowFailedError, match="workflow itself"):
        handle.result(timeout=0)


@pytest.mark.parametrize(
    ("args", "error"),
    [((1, 2), "TypeError"), ((object(),), "TypeError"), (("x" * 140_000,), "PayloadTooLargeError")],
)
def test_wrong_arguments_fail_the_run_in_the_round_that_gave_them(tmp_path, args, error):
    with belaydb.App(tmp_path / "wf.db", max_payload_bytes=131072) as app:
        calls = []

        @app.step()
        def work():
            calls.append(1)

        @app.workflow()
        def loop(n):
            work()
            belaydb.continue_as_new(*args)

        handle = app.start(loop, 1)
        drain(app)
        with pytest.raises(belaydb.WorkflowFailedError, match=error):
            handle.result(timeout=0)
        assert (len(calls), len(handle.history())) == (1, 1)


def test_code_that_swallows_everything_still_goes_on(app):
    rounds = []

    @app.workflow()
    def loop(n):
        rounds.append(n)
        if n < 2:
            try:
                belaydb.continue_as_new(n + 1)
            except BaseException:
                pass
        return "done"

    handle = app.start(loop, 1)
    drain(app)
    assert (rounds, handle.result(timeout=0)) == ([1, 2], "done")


def test_g10_a_step_left_out_of_the_round_is_a_divergence(app, clock):
    called = [True]

    @app.step()
    def work():
        pass

    @app.workflow()
    def loop(n):
        if called[0]:
            work()
            belaydb.sleep(5)
        if n < 3:
            belaydb.continue_as_new(n + 1)

    handle = app.start(loop, 1)
    drain(app)
    called[0] = False
    clock.advance(5)
    drain(app)
    with pytest.raises(belaydb.WorkflowFailedError, match="diverged"):
        handle.result(timeout=0)


KILLED = """
import sys, time, belaydb
app = belaydb.App(sys.argv[1], lease_seconds=0.5)

@app.transaction_step()
def lap(tx, n):
    tx.execute("CREATE TABLE IF NOT EXISTS laps (n INTEGER)")
    tx.execute("INSERT INTO laps VALUES (?)", (n,))

@app.workflow()
def loop(n):
    lap(n)
    if n < 60:
        belaydb.continue_as_new(n + 1)
    return n

app.start(loop, 1, workflow_id="w")
print("ready", flush=True)
while app.handle("w").status() == "pending":
    # Returns at once while the killed worker's lease is still valid.
    app.run_worker(until_idle=True, poll_interval=0.01)
    time.sleep(0.01)
print("done", app.handle("w").result(timeout=60), flush=True)
"""


def test_g17_killed_again_and_again_no_round_is_lost_or_run_twice(tmp_path):
    """Kills land anywhere, also at the switch. The number of rounds is what
    counts: each adds its number to a table, in the transaction of its step."""
    import random

    script, db = tmp_path / "loop.py", tmp_path / "wf.db"
    script.write_text(textwrap.dedent(KILLED))
    seed = random.randrange(2**32)
    print(f"seed {seed}")
    rng = random.Random(seed)
    for attempt in range(60):
        process = subprocess.Popen(
            [sys.executable, str(script), str(db)], stdout=subprocess.PIPE, text=True
        )
        assert process.stdout.readline() == "ready\n"
        try:
            process.wait(timeout=rng.uniform(0, 0.15) if attempt < 6 else 60)
        except subprocess.TimeoutExpired:
            process.kill()
        out = process.communicate()[0]
        if "done" in out:
            break
    assert out == "done 60\n", out
    with belaydb.App(db) as app:
        laps = [n for (n,) in app.query("SELECT n FROM laps ORDER BY rowid")]
    assert laps == list(range(1, 61))
    show = [sys.executable, "-m", "belaydb", "--json", "show", str(db), "w"]
    run = json.loads(subprocess.run(show, capture_output=True, check=True).stdout)
    assert (run["round"], run["state"]) == (60, "completed")


def test_the_example_in_the_guide_works(app, clock):
    """docs/src/long-running.md, as it stands there."""
    guide = pathlib.Path(__file__).parents[3] / "docs/src/long-running.md"
    if not guide.exists():
        pytest.skip("the docs are not part of this package")
    code = guide.read_text(encoding="utf-8").split("```python\n")[1].split("```")[0]
    looks, told = [], []

    @app.step("fetch")
    def fetch(url):
        looks.append(url)
        return "old" if len(looks) <= 150 else "new"

    @app.step("notify")
    def notify(url):
        told.append(len(looks))

    names = {"app": app, "belaydb": belaydb, "fetch": fetch, "notify": notify}
    exec(code, names)
    handle = app.start(names["watch"], "u", workflow_id="w")
    for _ in range(250):
        drain(app)
        clock.advance(60)
    assert told == [1, 151]  # what it saw last goes from round to round
    assert len(looks) == 250
    assert handle.status() == "pending"
    assert len(handle.history()) < 110  # only the steps of round 3
