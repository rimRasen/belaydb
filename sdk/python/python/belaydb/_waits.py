"""Messages, child workflows and parallel sleeps inside workflow code (API.md
sections 7, 12, 13).

Every function here is a step. Those that may have to wait ask the engine
first; if there is nothing yet, the run is suspended (`park`) as soon as none
of its branches can go on. The engine looks again while it suspends the run,
so nothing that arrives in between is missed.
"""

from __future__ import annotations

import asyncio
import hashlib
import time
from collections.abc import Callable
from typing import Any

from belaydb._errors import (
    AlreadyFinishedError,
    NotFoundError,
    NotInWorkflowError,
    WaitTimeoutError,
    WorkflowCancelledError,
    WorkflowConflictError,
    WorkflowFailedError,
)
from belaydb._fingerprint import fingerprint
from belaydb._runtime import (
    CANCELLED,
    CHILD,
    CHILD_CONFLICT,
    JSON,
    NOT_FOUND,
    SEND,
    SLEEP_STEP_NAME,
    TIMEOUT,
    UNDELIVERABLE,
    Branch,
    StepPos,
    _branch_var,
    _sleep_branch,
    _step_var,
    decode_payload,
    encode_json,
    seconds_to_ms,
    split_failure,
    workflow_def,
)

#: (kind, data, encoding) as the engine records it.
Outcome = tuple[str, bytes, str]

_MAX_NAME = 255
# How often a waiting branch looks whether the others are still busy, and how
# long it waits at first and at most before it asks the engine again.
_LOOK_SECONDS = 0.01
_FIRST_ASK_SECONDS = 0.01
_ASK_SECONDS = 1.0
# A sleep suspends the run after this time without progress, even if a branch
# is blocked by something belaydb does not know, like an asyncio.Semaphore.
_IDLE_SECONDS = 1.0
# When a task ends, asyncio needs some rounds of its loop until the code that
# awaits it runs: about one for each future in between, as in nested gathers.
_SETTLE_ROUNDS = 50


def _enter(function: str, *, want_async: bool) -> Branch:
    if _step_var.get() is not None:
        raise NotInWorkflowError(f"belaydb.{function} cannot be called inside a step")
    branch = _branch_var.get()
    if branch is None:
        raise NotInWorkflowError(f"belaydb.{function} can only be called inside a running workflow")
    if branch.run.is_async and not want_async:
        raise TypeError(f"use `await belaydb.{function}_async(...)` in an async workflow")
    if not branch.run.is_async and want_async:
        raise TypeError(f"use the plain form of belaydb.{function} in a sync workflow")
    return branch


def _name(kind: str, what: str) -> str:
    """The recorded name of the step. It holds the topic or target, so that a
    changed one is found on a replay (G10)."""
    name = f"{kind}:{what}"
    if len(name.encode()) > _MAX_NAME:
        name = f"{kind}:#{hashlib.sha256(what.encode()).hexdigest()}"
    return name


def _check_str(what: str, value: Any) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{what} must be a str")
    return value


def timeout_ms(timeout: float | None) -> int | None:
    if timeout is None:
        return None
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
        raise TypeError("timeout must be a number or None")
    if not 0 <= timeout < float("inf"):
        raise ValueError("timeout must be a finite number >= 0 or None")
    return seconds_to_ms(timeout)


def _value(outcome: Any, about: str, workflow: str = "") -> Any:
    """What a recorded outcome means to workflow code: a value or an error."""
    kind, data, encoding = outcome[0], bytes(outcome[1]), outcome[2]
    if encoding == SEND:
        return data == b"sent"
    if encoding == CHILD:
        return ChildHandle(data.decode())
    if encoding == TIMEOUT:
        raise WaitTimeoutError(f"nothing arrived in time: {about}")
    if encoding == UNDELIVERABLE:
        if data == b"not_found":
            raise NotFoundError(f"unknown workflow id {about!r}")
        raise AlreadyFinishedError(f"workflow {about!r} is already {data.decode()}")
    if encoding == NOT_FOUND:
        raise NotFoundError(f"unknown workflow id {about!r}")
    if encoding == CANCELLED:
        raise WorkflowCancelledError(about)
    if encoding == CHILD_CONFLICT:
        raise WorkflowConflictError(data.decode(), "another one or another input", workflow)
    value = decode_payload(data, encoding)
    if kind == "ok":
        return value
    raise WorkflowFailedError(*split_failure(value), about)


def _once(branch: Branch, pos: StepPos, name: str, args: bytes | None, run: Callable[[], Any]) -> Any:
    """The recorded outcome of a step that never waits; `run` it if there is none."""
    ctx = branch.run
    found = ctx.call("lookup_step", ctx.workflow_id, pos.index, name, pos.branch, args)
    return found if found is not None else run()


# --------------------------------------------------------------------------
# Waiting


def _wait(branch: Branch, pos: StepPos, name: str, ask: Callable[[], Outcome | None]) -> Any:
    ctx = branch.run
    while True:
        found = _once(branch, pos, name, None, ask)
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


async def _wait_async(
    branch: Branch,
    pos: StepPos,
    name: str,
    ask: Callable[[], Outcome | None],
    *,
    is_sleep: bool = False,
) -> Any:
    ctx, loop, task = branch.run, asyncio.get_running_loop(), asyncio.current_task()
    pause = _FIRST_ASK_SECONDS
    while True:
        # Until the engine has answered, the wait may not be stored yet. If the
        # run were parked now, this branch would be missing from the list, and
        # what it waits for would wake nobody (D157).
        with branch.working(asking=True):
            found = await asyncio.to_thread(_once, branch, pos, name, None, ask)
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
                    or (is_sleep and ctx.idle_for() >= _IDLE_SECONDS)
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


async def sleep_async(seconds: float) -> None:
    """Durable sleep in an async workflow: ``await belaydb.sleep_async(s)``."""
    branch = _sleep_branch(seconds, want_async=True)
    ctx, pos, ms = branch.run, branch.next_pos(), seconds_to_ms(seconds)

    def ask() -> Any:
        return ctx.call("begin_sleep", ctx.lease, pos.index, SLEEP_STEP_NAME, ms, pos.branch)

    await _wait_async(branch, pos, SLEEP_STEP_NAME, ask, is_sleep=True)


# --------------------------------------------------------------------------
# Messages


def _send(branch: Branch, pos: StepPos, to: Any, value: Any, topic: Any, key: Any) -> bool:
    ctx = branch.run
    to, topic = _check_str("workflow_id", to), _check_str("topic", topic)
    if key is not None:
        _check_str("idempotency_key", key)
    data, name = encode_json(value), _name("send", topic)
    args = fingerprint(None, (to, value, key), {})

    def run() -> Any:
        return ctx.call(
            "send_step", ctx.lease, pos.index, name, to, topic, data, JSON, key, pos.branch, args
        )

    return bool(_value(_once(branch, pos, name, args, run), to))


def send(
    workflow_id: str, value: Any, *, topic: str = "default", idempotency_key: str | None = None
) -> bool:
    """Send a message to another run, exactly once (API.md section 12)."""
    branch = _enter("send", want_async=False)
    return _send(branch, branch.next_pos(), workflow_id, value, topic, idempotency_key)


async def send_async(
    workflow_id: str, value: Any, *, topic: str = "default", idempotency_key: str | None = None
) -> bool:
    """:func:`send` for async workflows."""
    branch = _enter("send", want_async=True)
    pos = branch.next_pos()
    with branch.working():
        return await asyncio.to_thread(
            _send, branch, pos, workflow_id, value, topic, idempotency_key
        )


def _receiver(branch: Branch, pos: StepPos, topic: Any, timeout: Any) -> tuple[str, Any]:
    ctx, name, ms = branch.run, _name("recv", _check_str("topic", topic)), timeout_ms(timeout)
    return name, lambda: ctx.call("recv", ctx.lease, pos.index, name, topic, ms, pos.branch)


def recv(topic: str = "default", *, timeout: float | None = None) -> Any:
    """Take the next message of `topic`; wait if there is none (API.md section 12)."""
    branch = _enter("recv", want_async=False)
    pos = branch.next_pos()
    name, ask = _receiver(branch, pos, topic, timeout)
    return _value(_wait(branch, pos, name, ask), f"message of topic {topic!r}")


async def recv_async(topic: str = "default", *, timeout: float | None = None) -> Any:
    """:func:`recv` for async workflows."""
    branch = _enter("recv", want_async=True)
    pos = branch.next_pos()
    name, ask = _receiver(branch, pos, topic, timeout)
    return _value(await _wait_async(branch, pos, name, ask), f"message of topic {topic!r}")


# --------------------------------------------------------------------------
# Child workflows


class ChildHandle:
    """Another run, as seen from workflow code (API.md section 13)."""

    def __init__(self, workflow_id: str) -> None:
        self.workflow_id = _check_str("workflow_id", workflow_id)

    def __repr__(self) -> str:
        return f"ChildHandle({self.workflow_id!r})"

    def _asker(self, branch: Branch, pos: StepPos, timeout: Any) -> tuple[str, Any]:
        ctx, ms, target = branch.run, timeout_ms(timeout), self.workflow_id
        name = _name("result", target)
        return name, lambda: ctx.call(
            "wait_run", ctx.lease, pos.index, name, target, ms, pos.branch
        )

    def result(self, timeout: float | None = None) -> Any:
        """Wait for the run to end and return its result."""
        branch = _enter("result", want_async=False)
        pos = branch.next_pos()
        name, ask = self._asker(branch, pos, timeout)
        return _value(_wait(branch, pos, name, ask), self.workflow_id)

    async def result_async(self, timeout: float | None = None) -> Any:
        """:meth:`result` for async workflows."""
        branch = _enter("result", want_async=True)
        pos = branch.next_pos()
        name, ask = self._asker(branch, pos, timeout)
        return _value(await _wait_async(branch, pos, name, ask), self.workflow_id)


def _start_child(
    branch: Branch, pos: StepPos, fn: Any, child_id: Any, queue: Any, args: tuple, kwargs: dict
) -> ChildHandle:
    ctx, workflow = branch.run, workflow_def(fn, "start_child").name
    if child_id is not None:
        _check_str("workflow_id", child_id)
    if queue is not None:
        _check_str("queue", queue)
    data, name = encode_json({"args": list(args), "kwargs": kwargs}), _name("child", workflow)
    prints = fingerprint(None, (child_id, *args), kwargs)

    def run() -> Any:
        return ctx.call(
            "start_child", ctx.lease, pos.index, name, child_id, workflow, data, JSON, queue,
            pos.branch, prints,
        )  # fmt: skip

    child: ChildHandle = _value(_once(branch, pos, name, prints, run), "", workflow)
    return child


def start_child(
    workflow_fn: Callable[..., Any],
    /,
    *args: Any,
    workflow_id: str | None = None,
    queue: str | None = None,
    **kwargs: Any,
) -> ChildHandle:
    """Start another workflow, exactly once (API.md section 13)."""
    branch = _enter("start_child", want_async=False)
    return _start_child(branch, branch.next_pos(), workflow_fn, workflow_id, queue, args, kwargs)


async def start_child_async(
    workflow_fn: Callable[..., Any],
    /,
    *args: Any,
    workflow_id: str | None = None,
    queue: str | None = None,
    **kwargs: Any,
) -> ChildHandle:
    """:func:`start_child` for async workflows."""
    branch = _enter("start_child", want_async=True)
    pos = branch.next_pos()
    with branch.working():
        return await asyncio.to_thread(
            _start_child, branch, pos, workflow_fn, workflow_id, queue, args, kwargs
        )
