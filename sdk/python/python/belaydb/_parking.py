"""Suspending a run whose steps wait: for a message, another run, a time, or their
next look (API.md sections 7, 12, 21).

`_waits.py` and `_runtime.py` both need it, so it imports neither.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from belaydb._runtime import Branch, RunContext, StepPos

# How often a waiting branch looks whether the others are still busy, and how
# long it waits at first and at most before it asks the engine again.
_LOOK_SECONDS = 0.01
_FIRST_ASK_SECONDS = 0.01
_ASK_SECONDS = 1.0
# A wait for a time suspends the run after this time without progress, even if a branch
# is blocked by something belaydb does not know, like an asyncio.Semaphore.
_IDLE_SECONDS = 1.0
# When a task ends, asyncio needs some rounds of its loop until the code that
# awaits it runs: about one for each future in between, as in nested gathers.
_SETTLE_ROUNDS = 50


def wait(ctx: RunContext, pos: StepPos, ask: Callable[[], Any]) -> Any:
    """Suspend the run until `ask` returns something for the step at `pos`."""
    while True:
        found = ask()
        if found is not None:
            return found
        if ctx.should_stop():
            ctx.abandon_for_stop()
        if ctx.call("park", ctx.lease, [(pos.branch, pos.index)]):
            ctx.suspend()


async def _nothing_will_go_on(ctx: RunContext) -> bool:
    """`nothing_can_go_on`, and not just because a task that has ended is yet to
    wake its parent (D151). There is no `await` between the last look and the
    return, so the answer still holds when the caller gets it."""
    if ctx.settling or not ctx.nothing_can_go_on():
        return False
    ctx.settling = True  # one branch at a time is enough
    try:
        tasks, waiting = set(ctx.tasks), set(ctx.waiting)
        for _ in range(_SETTLE_ROUNDS):
            await asyncio.sleep(0)
            if ctx.dead or ctx.parking or not ctx.nothing_can_go_on():
                return False
            if tasks != set(ctx.tasks) or waiting != set(ctx.waiting):
                return False
        return True
    finally:
        ctx.settling = False


async def wait_async(
    branch: Branch, pos: StepPos, ask: Callable[[], Any], *, only_time: bool = False
) -> Any:
    """Wait until `ask` returns something for the step at `pos`; suspend the run
    when no branch can go on. `only_time`: the step waits for nothing else, so
    suspending is safe even if a branch is blocked by something unknown (D158)."""
    ctx, loop, task = branch.run, asyncio.get_running_loop(), asyncio.current_task()
    pause = _FIRST_ASK_SECONDS
    while True:
        # Until the engine has answered, the wait may not be stored yet. If the
        # run were parked now, this branch would be missing from the list, and
        # what it waits for would wake nobody (D157).
        with branch.working(asking=True):
            found = await asyncio.to_thread(ask)
        if found is not None:
            ctx.last_progress = time.monotonic()
            return found
        ctx.waiting[task] = pos
        try:
            ask_again = loop.time() + pause
            pause = min(2 * pause, _ASK_SECONDS)
            # While another branch suspends the run, this one must keep
            # waiting: its position is in the list that the engine checks.
            while ctx.parking or loop.time() < ask_again:
                if ctx.dead:
                    ctx.suspend()
                if ctx.should_stop():
                    ctx.abandon_for_stop()
                if not ctx.parking and (
                    await _nothing_will_go_on(ctx)
                    or (only_time and ctx.idle_for() >= _IDLE_SECONDS)
                ):
                    ctx.parking = True
                    try:
                        steps = [(p.branch, p.index) for p in ctx.waiting.values()]
                        if await asyncio.to_thread(ctx.call, "park", ctx.lease, steps):
                            ctx.suspend()
                    finally:
                        ctx.parking = False
                    # Something has arrived, for this branch or another one.
                    for other in ctx.waiting:
                        ctx.ask_now.add(other)
                if task in ctx.ask_now:
                    ctx.ask_now.discard(task)
                    break
                await asyncio.sleep(_LOOK_SECONDS)
        finally:
            del ctx.waiting[task]
