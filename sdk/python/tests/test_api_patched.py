"""Changing workflow code under unfinished runs (API.md section 18)."""

from __future__ import annotations

import asyncio
import subprocess
import sys
import textwrap

import pytest

import belaydb


class Version:
    """One deployment: an App over the same file with its own workflow code."""

    def __init__(self, path, clock):
        self.app = belaydb.App(path, clock=clock)
        self.calls: list[str] = []

    def step(self, name, fail=False):
        @self.app.step(name=name)
        def body():
            self.calls.append(name)
            if fail:
                raise ValueError(name)
            return name, belaydb.idempotency_key()

        return body

    def drain(self):
        self.app.run_worker(until_idle=True, poll_interval=0.01)


@pytest.fixture
def deploy(tmp_path):
    clock, versions = belaydb.ManualClock(), []

    def new_version():
        if versions:
            versions[-1].app.close()
        versions.append(Version(tmp_path / "p.db", clock))
        return versions[-1]

    new_version.clock = clock
    yield new_version
    versions[-1].app.close()


def define(v, old_steps, new_steps=None):
    """`first`, then the old steps, or the new ones under `patched`; then a
    day's sleep and `last`. Returns what the steps returned."""
    first, last = v.step("first"), v.step("last")
    old = [v.step(n) for n in old_steps]
    new = [v.step(n) for n in new_steps or []]

    @v.app.workflow(name="flow")
    def flow():
        got = [first()]
        got += [s() for s in (new if new and belaydb.patched("p") else old)]
        belaydb.sleep(86400)
        return [*got, last()]

    return flow


def names(handle):
    return [name for name, _key in handle.result(timeout=0)]


def test_old_runs_finish_with_the_old_code_and_new_runs_take_the_new(deploy):
    v1 = deploy()
    v1.app.start(define(v1, ["a", "b"]), workflow_id="old")
    v1.drain()
    v2 = deploy()
    flow = define(v2, ["a", "b"], ["c"])
    v2.app.start(flow, workflow_id="new")
    v2.drain()
    deploy.clock.advance(86400)
    v2.drain()
    assert names(v2.app.handle("old")) == ["first", "a", "b", "last"]
    assert names(v2.app.handle("new")) == ["first", "c", "last"]
    # When no old run is left, the `if` can go. `patched` left no gap.
    v2.app.start(flow, workflow_id="newer")
    v2.drain()
    v3 = deploy()
    define(v3, ["c"])
    deploy.clock.advance(86400)
    v3.drain()
    assert names(v3.app.handle("newer")) == ["first", "c", "last"]


def test_without_patched_the_old_run_diverges(deploy):
    """The reason for all this (G10)."""
    v1 = deploy()
    v1.app.start(define(v1, ["a"]), workflow_id="old")
    v1.drain()
    v2 = deploy()
    define(v2, ["c"])
    deploy.clock.advance(86400)
    v2.drain()
    with pytest.raises(belaydb.WorkflowFailedError) as e:
        v2.app.handle("old").result(timeout=0)
    assert e.value.error_type == "DivergenceError"


def test_g4_patched_does_not_change_the_key_of_the_next_step(deploy):
    keys = {}
    for version in ("without", "with"):
        v = deploy()
        pay = v.step("pay")

        @v.app.workflow(name=version)
        def flow(ask=(version == "with"), pay=pay):
            if ask:
                assert belaydb.patched("p")
                assert belaydb.patched("q")
            return pay()

        h = v.app.start(flow, workflow_id=version)
        v.drain()
        keys[version] = h.result(timeout=0)[1].split(version)[1]
        assert [s.index for s in h.history()] == [0]
    assert keys["with"] == keys["without"]


@pytest.mark.parametrize("old_code_ran", [True, False])
def test_async_branches(deploy, old_code_ran):
    """The change comes before, inside and after parallel branches."""

    def version(v, new):
        def step(name):
            @v.app.step(name=name)
            async def body():
                v.calls.append(name)
                return name

            return body

        steps = {n: step(n) for n in "abcdef"}

        async def patched(name):
            return new and await belaydb.patched_async(name)

        async def left():
            return await steps["d" if await patched("inside") else "a"]()

        async def right():
            await belaydb.sleep_async(60)
            return await steps["b"]()

        @v.app.workflow(name="flow")
        async def flow():
            got = [await steps["e"]()] if await patched("before") else []
            got += await asyncio.gather(left(), right())
            return [*got, await steps["f" if await patched("after") else "c"]()]

        return flow

    v1 = deploy()
    flow = version(v1, new=False)
    if old_code_ran:
        v1.app.start(flow, workflow_id="w")
        v1.drain()
        assert v1.calls == ["a"]
    v2 = deploy()
    flow = version(v2, new=True)
    v2.app.start(flow, workflow_id="w")
    v2.drain()
    deploy.clock.advance(60)
    v2.drain()
    # The old run hadn't come to `after` yet, so it takes that change.
    expected = ["a", "b", "f"] if old_code_ran else ["e", "d", "b", "f"]
    assert v2.app.handle("w").result(timeout=0) == expected


def test_a_run_that_failed_keeps_the_old_code_when_it_is_retried(deploy):
    v1 = deploy()
    bad = v1.step("bad", fail=True)
    flow = v1.app.workflow(name="flow")(lambda: bad())
    v1.app.start(flow, workflow_id="w")
    v1.drain()
    v2 = deploy()
    fixed, new = v2.step("bad"), v2.step("new")
    v2.app.workflow(name="flow")(lambda: new() if belaydb.patched("p") else fixed())
    v2.app.handle("w").retry()
    v2.drain()
    assert v2.app.handle("w").result(timeout=0)[0] == "bad"


def test_the_answer_survives_a_kill(tmp_path):
    """The process dies in the first step of the new code: then nothing but
    the answer is stored."""
    program = textwrap.dedent(
        """
        import os, sys, time, belaydb
        time.sleep(0.8)  # until the lease of the process before has expired
        app = belaydb.App(sys.argv[1], lease_seconds=0.5)
        @app.step()
        def new():
            if sys.argv[2] == "die":
                os._exit(9)
            return "new"
        @app.workflow()
        def flow():
            return new() if belaydb.patched("p") else "old"
        app.start(flow, workflow_id="w")
        app.run_worker(until_idle=True)
        print(app.handle("w").result(timeout=30))
        """
    )

    def run(mode):
        args = [sys.executable, "-c", program, str(tmp_path / "k.db"), mode]
        return subprocess.run(args, capture_output=True, text=True, timeout=60, check=False)

    for _ in range(2):
        died = run("die")
        assert died.returncode == 9, died.stderr
    shown = subprocess.run(
        [sys.executable, "-m", "belaydb", "show", str(tmp_path / "k.db"), "w"],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert "patched   p (before step 0)" in shown.stdout, shown.stdout + shown.stderr
    assert "no steps recorded" in shown.stdout
    assert run("live").stdout.strip() == "new"


def test_wrong_use(deploy):
    v = deploy()
    with pytest.raises(belaydb.NotInWorkflowError):
        belaydb.patched("p")
    seen = []

    def attempt(f):
        try:
            f()
        except (TypeError, ValueError, belaydb.NotInWorkflowError) as e:
            seen.append(type(e).__name__)

    step = v.app.step(name="s")(lambda: attempt(lambda: belaydb.patched("p")))

    @v.app.workflow()
    def sync_flow():
        step()
        attempt(lambda: belaydb.patched(""))
        attempt(lambda: belaydb.patched(3))
        attempt(lambda: belaydb.patched_async("p"))

    @v.app.workflow()
    async def async_flow():
        attempt(lambda: belaydb.patched("p"))
        # The dangerous mistake: `if` without `await` must not mean yes.
        attempt(lambda: bool(belaydb.patched_async("p")))

    for flow in (sync_flow, async_flow):
        h = v.app.start(flow)
        v.drain()
        h.result(timeout=0)
    assert seen[0] == "NotInWorkflowError"
    assert set(seen[1:3]) <= {"ValueError", "TypeError"}
    assert seen[3:] == ["TypeError", "TypeError", "TypeError"]
