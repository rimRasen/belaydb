"""Per-run execution state and the step/sleep machinery (API.md sections 3, 5, 7, 10).

A running workflow has a :class:`RunContext`, reached through the
:class:`Branch` stored in a ``ContextVar``. Context variables are per thread
and per asyncio task, so the same code works for sync workflows (one pool
thread per run) and async workflows (one task per run on the worker's loop,
plus one task and one branch per parallel part).

Suspension, abandonment and divergence unwind workflow code with internal
exceptions that derive from ``BaseException``: user code that catches
``Exception`` must not be able to swallow them, or a suspended run would keep
executing without a lease.
"""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import inspect
import json
import logging
import math
import threading
import time
import unicodedata
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any, Callable, NamedTuple, NoReturn

from belaydb import _native
from belaydb._errors import (
    BelayError,
    DivergenceError,
    LeaseLostError,
    NotFoundError,
    NotInStepError,
    NotInWorkflowError,
    PayloadTooLargeError,
    SqlError,
    StepError,
    StorageError,
)
from belaydb._fingerprint import fingerprint
from belaydb._log import emit, run_fields
from belaydb._parking import wait, wait_async
from belaydb._telemetry import Recording, Telemetry
from belaydb._transactions import Transaction


JSON = "json"
SLEEP_ENCODING: str = _native.SLEEP_ENCODING
RECOVERY_LIMIT_ENCODING: str = _native.RECOVERY_LIMIT_ENCODING
SEND: str = _native.SEND_ENCODING
UNDELIVERABLE: str = _native.UNDELIVERABLE_ENCODING
TIMEOUT: str = _native.TIMEOUT_ENCODING
CHILD: str = _native.CHILD_ENCODING
CHILD_CONFLICT: str = _native.CHILD_CONFLICT_ENCODING
CANCELLED: str = _native.CANCELLED_ENCODING
NOT_FOUND: str = _native.NOT_FOUND_ENCODING

_WORKFLOW_ATTR = "__belaydb_workflow__"
# Step name recorded for `belaydb.sleep` / `belaydb.sleep_async` calls.
SLEEP_STEP_NAME = "belaydb.sleep"
MAX_NAME_BYTES = 255


# --------------------------------------------------------------------------
# Internal control-flow exceptions (never seen by users unless they catch
# BaseException, which API.md section 5 tells them not to do).


class _RunInterrupt(BaseException):
    """Base of the internal exceptions that stop executing a run."""


class _Suspended(_RunInterrupt):
    """The run gave its lease back (sleep or scheduled retry)."""


class _Continued(_RunInterrupt):
    """The round is over; the next one begins with this input (section 20)."""

    def __init__(self, data: bytes) -> None:
        super().__init__("continue_as_new")
        self.data = data


class _Abandoned(_RunInterrupt):
    """The run must stop with no further writes (lease lost, storage error, stop)."""


class _Diverged(_RunInterrupt):
    """Replay called a different step than the history has (G10)."""

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


_PRIORITY: dict[type, int] = {_Suspended: 0, _Continued: 0, _Abandoned: 1, _Diverged: 2}


# --------------------------------------------------------------------------
# Payload helpers


def encode_json(value: Any) -> bytes:
    """`json.dumps` with default settings (TypeError if not serializable)."""
    return json.dumps(value).encode("utf-8")


def decode_payload(data: bytes, encoding: str) -> Any:
    if encoding == JSON:
        return json.loads(data.decode("utf-8"))
    if encoding == SLEEP_ENCODING:
        return {"sleep_until_ms": int(data.decode("ascii"))}
    if encoding == RECOVERY_LIMIT_ENCODING:
        # Written by the engine, which knows nothing about JSON payloads.
        return {
            "type": "RecoveryLimitError",
            "message": f"given up after {data.decode('ascii')} recoveries in a row without "
            "finishing a step: its worker process keeps dying or stalling while it runs",
        }
    # What the engine records for sends, waits and children (sections 12, 13),
    # for `history()`. Workflow code gets a value or an exception instead.
    text = data.decode("utf-8")
    if encoding == SEND:
        return text
    if encoding == CHILD:
        return {"workflow_id": text}
    failures = {
        UNDELIVERABLE: ("NotFoundError", "unknown workflow id")
        if text == "not_found"
        else ("AlreadyFinishedError", f"the workflow is already {text}"),
        TIMEOUT: ("WaitTimeoutError", "nothing arrived in time"),
        CHILD_CONFLICT: ("WorkflowConflictError", f"{text!r} is another workflow or has other input"),
        CANCELLED: ("WorkflowCancelledError", f"workflow {text!r} was cancelled"),
        NOT_FOUND: ("NotFoundError", f"unknown workflow id {text!r}"),
    }
    if encoding in failures:
        etype, message = failures[encoding]
        return {"type": etype, "message": message}
    raise BelayError(f"cannot decode a payload with encoding {encoding!r}")


def workflow_def(fn: Any, caller: str) -> Any:
    """The definition behind a function decorated with ``@app.workflow()``."""
    definition = getattr(fn, _WORKFLOW_ATTR, None)
    if definition is None:
        raise TypeError(f"{caller}() needs a function decorated with @app.workflow()")
    return definition


def failure_payload(exc: BaseException) -> dict[str, Any]:
    message = str(exc)
    if len(message) > MAX_MESSAGE_CHARS:
        # Some exceptions quote a whole document. Over the payload limit the
        # failure could not be recorded at all.
        message = message[:MAX_MESSAGE_CHARS] + "... [cut]"
    return {"type": type(exc).__name__, "message": message}


def split_failure(value: Any) -> tuple[str, str]:
    """(type, message) of a recorded failure payload, tolerantly."""
    if isinstance(value, dict):
        return (str(value.get("type", "Error")), str(value.get("message", "")))
    return ("Error", str(value))


def validate_name(kind: str, name: str) -> str:
    if not isinstance(name, str):
        raise TypeError(f"{kind} name must be a str, got {type(name).__name__}")
    if not name or len(name.encode("utf-8")) > MAX_NAME_BYTES:
        raise ValueError(f"{kind} name must be 1-{MAX_NAME_BYTES} bytes, got {name!r}")
    if any(unicodedata.category(ch) == "Cc" for ch in name):
        raise ValueError(f"{kind} name must not contain control characters: {name!r}")
    return name


MAX_MESSAGE_CHARS = 10_000


def seconds_to_ms(seconds: float) -> int:
    # Round up so a sleep or backoff is never shorter than asked. Capped at
    # what the engine can store, some 146 million years.
    return int(math.ceil(min(seconds * 1000.0, 2.0**62)))


# --------------------------------------------------------------------------
# Definitions


@dataclass(frozen=True)
class Retry:
    """Retry policy of a step (API.md section 3). Times in seconds."""

    max_attempts: int = 3
    initial_backoff: float = 1.0
    max_backoff: float = 60.0

    def __post_init__(self) -> None:
        if isinstance(self.max_attempts, bool) or not isinstance(self.max_attempts, int):
            raise ValueError("max_attempts must be an int")
        if not 1 <= self.max_attempts <= 0xFFFF_FFFF:
            raise ValueError("max_attempts must be at least 1")
        for field in ("initial_backoff", "max_backoff"):
            v = getattr(self, field)
            if isinstance(v, bool) or not isinstance(v, (int, float)):
                raise ValueError(f"{field} must be a number of seconds")
            if not math.isfinite(v) or v < 0:
                raise ValueError(f"{field} must be a finite number >= 0")
        if self.max_backoff < self.initial_backoff:
            raise ValueError("max_backoff must be >= initial_backoff")


class NotYet(Exception):
    """Raise it in a step that has nothing to return yet: the step is executed
    again after `after` seconds (API.md section 21). It is no failure and uses up
    no retries. `timeout`: how many seconds the step may go on saying so, counted
    from the first time; then it fails."""

    def __init__(self, after: float, *, timeout: float | None = None) -> None:
        self.after = _seconds("after", after)
        self.timeout = None if timeout is None else _seconds("timeout", timeout)
        super().__init__(after)

    def __str__(self) -> str:
        return f"not yet; try again in {self.after:g} s"


def _seconds(what: str, value: Any) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{what} must be a number of seconds")
    if not math.isfinite(value) or value < 0:
        raise ValueError(f"{what} must be a finite number >= 0")
    return value


NO_RETRY = Retry(max_attempts=1, initial_backoff=0.0, max_backoff=0.0)


@dataclass(frozen=True)
class StepDef:
    fn: Callable[..., Any]
    name: str
    retry: Retry
    timeout: float | None
    is_async: bool
    check_args: bool
    signature: inspect.Signature | None

    def fingerprint(self, args: tuple, kwargs: dict) -> bytes | None:
        return fingerprint(self.signature, args, kwargs) if self.check_args else None


# --------------------------------------------------------------------------
# Step positions (API.md section 3, DECISIONS D101)


class StepPos(NamedTuple):
    """Position of a step call: its branch and its place in that branch."""

    branch: str
    index: int

    def __str__(self) -> str:
        return f"{self.branch}/{self.index}" if self.branch else str(self.index)


class Recorded(NamedTuple):
    """The outcome of a finished step."""

    ok: bool
    value: Any
    attempts: int


class Branch:
    """One sequential line of a run's code, numbering its own steps.

    Parallel branches finish in any order, so a counter shared by the whole
    run would number their steps differently on a replay and hand one branch
    another's results. Each branch therefore counts for itself, and gets its
    own number when it is *created*, which the parent's code does in a fixed
    order. When it runs or finishes plays no part.
    """

    def __init__(self, run: RunContext, path: str = "") -> None:
        self.run = run
        self.path = path
        self._lock = threading.Lock()  # threads started by the branch share it
        self._steps = 0
        self._children = 0
        self.parent: Branch | None = None
        #: Steps that the branch's own task is executing (event loop only).
        self.busy = 0

    @contextlib.contextmanager
    def working(self, *, asking: bool = False) -> Iterator[None]:
        """`asking`: only asks whether a wait is over, which is no progress."""
        self.busy += 1
        try:
            yield
        finally:
            self.busy -= 1
            if not asking:
                self.run.last_progress = time.monotonic()

    def next_pos(self) -> StepPos:
        with self._lock:
            index = self._steps
            self._steps += 1
        return StepPos(self.path, index)

    def here(self) -> tuple[StepPos, int]:
        """The position of the next step and the number of the next child.
        Uses up neither."""
        with self._lock:
            return StepPos(self.path, self._steps), self._children

    def steps_called(self) -> int:
        with self._lock:
            return self._steps

    def child(self) -> Branch:
        with self._lock:
            n = self._children
            self._children += 1
        branch = Branch(self.run, f"{self.path}.{n}" if self.path else str(n))
        branch.parent = self
        return branch


def branch_task_factory(loop: asyncio.AbstractEventLoop, coro: Any, **kwargs: Any) -> Any:
    """Task factory of the worker's loop: a task that workflow code creates
    (``gather``, ``TaskGroup``, ``create_task``) becomes a new branch.

    Runs inside ``create_task``, so in the creator's order. Tasks created
    inside a step are not workflow code and get no branch.
    """
    parent = _branch_var.get()
    if parent is not None and _step_var.get() is None:
        given = kwargs.get("context")
        # An explicitly passed context is copied, not used directly: two tasks
        # may be given the same one, and they must not share a branch.
        context = contextvars.copy_context() if given is None else given.copy()
        branch = parent.child()
        context.run(_branch_var.set, branch)
        kwargs["context"] = context
        task = asyncio.Task(coro, loop=loop, **kwargs)
        parent.run.tasks[task] = branch
        return task
    return asyncio.Task(coro, loop=loop, **kwargs)


# --------------------------------------------------------------------------
# Run context


class RunContext:
    """State of one run being executed by a worker, shared with its renewal thread."""

    def __init__(
        self, engine: Any, lease: Any, *, is_async: bool, telemetry: Telemetry | None = None
    ) -> None:
        self.engine = engine
        self.telemetry = telemetry or Telemetry()
        self.recording = Recording()  # of this execution; the worker replaces it
        self.workflow_id: str = lease.workflow_id
        self.name: str = lease.name
        self.round: int = lease.round
        # The workflow function; the worker sets it.
        self.fn: Callable[..., Any] | None = None
        self.is_async = is_async
        self._lease = lease
        self._lock = threading.Lock()
        # Set by the renewal thread when the lease turned out to be lost, or
        # by an engine call that failed with LeaseLost.
        self.abandoned = threading.Event()
        # Set once the run has given its lease back or must stop: no more
        # engine writes may be attempted from workflow code.
        self.dead = False
        # Set when the worker is stopping: steps that still need executing
        # abandon the run (and give the lease back) instead of starting.
        self.stopping = False
        self.release_on_exit = False
        # The worker's `stop` event: checked directly so a step does not
        # start in the moment between `stop.set()` and the worker noticing.
        self.stop_event: threading.Event | None = None
        self.interrupt: _RunInterrupt | None = None
        self.main = Branch(self)
        # Async runs only, and touched only on the event loop: the tasks of
        # the run, and which of them wait at which step (see _parking.py).
        self.tasks: dict[Any, Branch] = {}
        self.waiting: dict[Any, StepPos] = {}
        self.ask_now: set[Any] = set()
        self.parking = False
        self.settling = False
        self.last_progress = time.monotonic()

    def idle_for(self) -> float:
        """Seconds since a step or wait ended; 0 while a branch is busy."""
        if any(b.busy for task, b in self.tasks.items() if not task.done()):
            return 0.0
        return time.monotonic() - self.last_progress

    def nothing_can_go_on(self) -> bool:
        """True if every task of the run waits for a message, a run or a time, or
        for tasks it created (API.md section 12, DECISIONS D151)."""
        self.tasks = {task: b for task, b in self.tasks.items() if not task.done()}
        parents = {b.parent for b in self.tasks.values()}
        return all(
            task in self.waiting or (b.busy == 0 and b in parents)
            for task, b in self.tasks.items()
        )

    @property
    def lease(self) -> Any:
        with self._lock:
            return self._lease

    @lease.setter
    def lease(self, value: Any) -> None:
        with self._lock:
            self._lease = value

    def should_stop(self) -> bool:
        return self.stopping or (self.stop_event is not None and self.stop_event.is_set())

    # Every engine call made on behalf of workflow code goes through here, so
    # the error mapping of API.md section 6 is in one place.
    def call(self, method: str, *args: Any) -> Any:
        return self.guarded(getattr(self.engine, method), *args)

    def record_step(self, pos: StepPos, name: str) -> Recording:
        return self.telemetry.step(self.lease, pos, name)

    def guarded(self, f: Callable[..., Any], *args: Any) -> Any:
        if self.dead or self.abandoned.is_set():
            raise self.stop_with(_Abandoned("run no longer owned by this worker"))
        try:
            return f(*args)
        except (LeaseLostError, NotFoundError):
            # Not found: another worker finished the run and it was pruned since.
            self.abandoned.set()
            emit(
                logging.INFO,
                "lease_lost",
                "lease lost; abandoning run %s",
                self.workflow_id,
                **run_fields(self.lease),
            )
            raise self.stop_with(_Abandoned("lease lost")) from None
        except (PayloadTooLargeError, SqlError):
            raise  # the workflow's own error, like a value that is not JSON
        except DivergenceError as e:
            raise self.stop_with(_Diverged(str(e))) from None
        except StorageError as e:
            emit(
                logging.WARNING,
                "storage_error",
                "storage error in run %s (%s); abandoning it until its lease expires",
                self.workflow_id,
                e,
                **run_fields(self.lease),
                error=str(e),
            )
            raise self.stop_with(_Abandoned("storage error")) from None
        except BelayError as e:
            emit(
                logging.ERROR,
                "engine_error",
                "engine error in run %s (%s); abandoning it",
                self.workflow_id,
                e,
                **run_fields(self.lease),
                error=str(e),
            )
            raise self.stop_with(_Abandoned("engine error")) from None

    def stop_with(self, interrupt: _RunInterrupt) -> _RunInterrupt:
        """Mark the run stopped and remember why; returns `interrupt` to raise.

        The worker decides the run's fate from `self.interrupt`, not from what
        workflow code finally raised or returned, so code that swallows the
        interrupt (bare `except:`) cannot make a diverged run complete. With
        concurrent async branches the most serious reason wins.
        """
        self.dead = True
        with self._lock:
            if _PRIORITY[type(interrupt)] > _PRIORITY.get(type(self.interrupt), -1):
                self.interrupt = interrupt
        return interrupt

    def suspend(self) -> None:
        raise self.stop_with(_Suspended())

    def abandon_for_stop(self) -> None:
        # The worker is stopping: do not start new work, hand the run back.
        self.release_on_exit = True
        raise self.stop_with(_Abandoned("worker stopping"))

    # --- step protocol (sync; async code runs these via asyncio.to_thread)

    def lookup(self, pos: StepPos, name: str, args: bytes | None) -> Recorded | None:
        found = self.call("lookup_step", self.lease, pos.index, name, pos.branch, args)
        if found is None:
            return None
        kind, data, encoding, attempts = found
        if encoding == SLEEP_ENCODING and name != SLEEP_STEP_NAME:
            raise self.stop_with(
                _Diverged(f"step {pos} of run {self.workflow_id!r} is a sleep, not {name!r}")
            )
        return Recorded(kind == "ok", decode_payload(bytes(data), encoding), attempts)

    def check_nothing_dropped(self) -> None:
        """The workflow returned: did it call every step of its history?

        A step the code no longer calls is never looked up, so no other check
        notices it (G10). Only the main line is checked: a branch may
        legitimately be cancelled before it repeats all its steps.
        """
        called = self.main.steps_called()
        found = self.call("recorded_from", self.lease, called, "")
        if found is not None:
            _branch, index, name = found
            raise self.stop_with(
                _Diverged(
                    f"workflow {self.workflow_id} diverged: it returned after {called} step(s), "
                    f"but history has {name!r} at step {index}"
                )
            )

    def record_ok(self, pos: StepPos, name: str, data: bytes, args: bytes | None) -> None:
        self.call("record_step", self.lease, pos.index, name, "ok", data, JSON, pos.branch, args)

    def report_failure(
        self, pos: StepPos, step: StepDef, exc: BaseException, args: bytes | None
    ) -> StepError:
        """Report a failed execution. Suspends (raises) or returns the StepError."""
        policy = step.retry
        payload = failure_payload(exc)
        kind, count, wake = self.call(
            "fail_step",
            self.lease,
            pos.index,
            step.name,
            encode_json(payload),
            JSON,
            policy.max_attempts,
            seconds_to_ms(policy.initial_backoff),
            seconds_to_ms(policy.max_backoff),
            pos.branch,
            args,
        )
        retry = kind == "retry"
        emit(
            logging.INFO,
            "step_retry" if retry else "step_failed",
            "step %s (%s) of run %s failed (%s), %s",
            pos,
            step.name,
            self.workflow_id,
            type(exc).__name__,
            f"failure {count}; it will be retried" if retry else f"giving up after {count} tries",
            **run_fields(self.lease),
            step=str(pos),
            step_name=step.name,
            error_type=type(exc).__name__,
            failures=count,
            **({"wake_at_ms": wake} if retry else {}),
        )
        if retry:
            self.suspend()
        return StepError(step.name, payload["type"], payload["message"], count)

    def report_not_yet(
        self, pos: StepPos, step: StepDef, says: NotYet, args: bytes | None
    ) -> StepError | None:
        """Store that the step is to be executed again later. Returns the
        StepError if it has been saying so for too long."""
        limit = says.timeout
        error = {
            "type": "WaitTimeoutError",
            "message": "" if limit is None else f'the step still said "not yet" after {limit:g} s',
        }
        again, value = self.call(
            "postpone_step",
            self.lease,
            pos.index,
            step.name,
            seconds_to_ms(says.after),
            None if limit is None else seconds_to_ms(limit),
            encode_json(error),
            JSON,
            pos.branch,
            args,
        )
        emit(
            logging.DEBUG if again else logging.INFO,
            "step_not_yet" if again else "step_failed",
            "step %s (%s) of run %s says not yet%s",
            pos,
            step.name,
            self.workflow_id,
            "" if again else f"; its time is over after {value} tries",
            **run_fields(self.lease),
            step=str(pos),
            step_name=step.name,
            **(
                {"wake_at_ms": value}
                if again
                else {"error_type": error["type"], "failures": value}
            ),
        )
        return None if again else StepError(step.name, error["type"], error["message"], value)

    def is_due(self, pos: StepPos) -> bool:
        """False while a step that said "not yet" must not be executed (G18)."""
        return self.call("postponed_until", self.lease, pos.index, pos.branch) is None

    def sleep_ms(self, pos: StepPos, ms: int) -> None:
        wake = self.call("sleep", self.lease, pos.index, SLEEP_STEP_NAME, ms, pos.branch)
        if wake is not None:
            self.suspend()


_branch_var: contextvars.ContextVar[Branch | None] = contextvars.ContextVar(
    "belaydb_branch", default=None
)
# (workflow_id, step position, round) while a step function executes.
_step_var: contextvars.ContextVar[tuple[str, StepPos, int] | None] = contextvars.ContextVar(
    "belaydb_step", default=None
)


def current_branch() -> Branch | None:
    """The branch executing in this thread/task, unless inside a step."""
    if _step_var.get() is not None:
        return None
    return _branch_var.get()


def recorded_value(found: Recorded, step_name: str) -> Any:
    if found.ok:
        return found.value
    etype, message = split_failure(found.value)
    raise StepError(step_name, etype, message, found.attempts)


# --------------------------------------------------------------------------
# Step execution


# Each `_execute_…` runs the step's function once and stores how it ended. If the
# function said "not yet", it stores nothing and returns the NotYet. Its caller
# stores that, waits, and executes the step again. Usually the wait suspends the
# run, and a replay goes on from there.


def _repeat(
    ctx: RunContext,
    pos: StepPos,
    step: StepDef,
    args_print: bytes | None,
    execute: Callable[[], Any],
) -> Any:
    while True:
        wait(ctx, pos, lambda: ctx.is_due(pos) or None)
        if ctx.should_stop():
            ctx.abandon_for_stop()
        result = execute()
        if not isinstance(result, NotYet):
            return result
        too_late = ctx.report_not_yet(pos, step, result, args_print)
        if too_late is not None:
            raise too_late from result


def _note_end(recording: Recording, exc: Exception) -> None:
    if isinstance(exc, NotYet):
        recording.ended("not_yet")
    else:
        recording.ended("error", type(exc).__name__)


def call_sync_step(step: StepDef, args: tuple, kwargs: dict) -> Any:
    branch = current_branch()
    if branch is None:
        # Outside a workflow (or nested in a step): a plain function call.
        return step.fn(*args, **kwargs)
    ctx = branch.run
    pos = branch.next_pos()
    # Taken before the step runs, because it may change its arguments.
    args_print = step.fingerprint(args, kwargs)
    found = ctx.lookup(pos, step.name, args_print)
    if found is not None:
        return recorded_value(found, step.name)
    return _repeat(
        ctx, pos, step, args_print, lambda: _execute_step(ctx, pos, step, args, kwargs, args_print)
    )


def _execute_step(
    ctx: RunContext,
    pos: StepPos,
    step: StepDef,
    args: tuple,
    kwargs: dict,
    args_print: bytes | None,
) -> Any:
    token = _step_var.set((ctx.workflow_id, pos, ctx.round))
    try:
        with ctx.record_step(pos, step.name) as recording:
            failure: Exception | None = None
            try:
                result = step.fn(*args, **kwargs)
            except Exception as exc:
                failure = exc
                _note_end(recording, exc)
    finally:
        _step_var.reset(token)
    if isinstance(failure, NotYet):
        return failure
    if failure is not None:
        err = ctx.report_failure(pos, step, failure, args_print)
        raise err from failure
    # A non-serializable result raises TypeError into the workflow, and
    # nothing is recorded (API.md section 3).
    data = encode_json(result)
    ctx.record_ok(pos, step.name, data, args_print)
    return json.loads(data)


def call_transaction_step(step: StepDef, engine: Any, args: tuple, kwargs: dict) -> Any:
    """Like `call_sync_step`, but the step's SQL and its result are committed
    in one transaction (G5, API.md section 15). `engine` returns the App's
    engine, for calls outside workflow code."""
    branch = current_branch()
    if branch is None:
        native = engine().begin_transaction()
        try:
            result = step.fn(Transaction(native), *args, **kwargs)
            native.commit(b"", JSON)
        finally:
            native.rollback()  # does nothing after a commit
        return result
    ctx = branch.run
    pos = branch.next_pos()
    args_print = step.fingerprint(args, kwargs)
    found = ctx.lookup(pos, step.name, args_print)
    if found is not None:
        return recorded_value(found, step.name)
    return _repeat(
        ctx,
        pos,
        step,
        args_print,
        lambda: _execute_transaction_step(ctx, pos, step, args, kwargs, args_print),
    )


def _execute_transaction_step(
    ctx: RunContext,
    pos: StepPos,
    step: StepDef,
    args: tuple,
    kwargs: dict,
    args_print: bytes | None,
) -> Any:
    native = ctx.call("begin_step", ctx.lease, pos.index, step.name, pos.branch, args_print)
    try:
        with ctx.record_step(pos, step.name) as recording:
            data, failure = _try_transaction(ctx, pos, step, native, args, kwargs)
            if failure is not None:
                _note_end(recording, failure)
    finally:
        # Before the failure is reported, which is a write of its own. After a
        # commit this does nothing.
        native.rollback()
    if isinstance(failure, NotYet):
        return failure
    if failure is not None:
        raise ctx.report_failure(pos, step, failure, args_print) from failure
    return json.loads(data)


def _try_transaction(
    ctx: RunContext, pos: StepPos, step: StepDef, native: Any, args: tuple, kwargs: dict
) -> tuple[bytes, Exception | None]:
    """Run the function and commit: its encoded result, or why the step failed."""
    token = _step_var.set((ctx.workflow_id, pos, ctx.round))
    try:
        result = step.fn(Transaction(native, ctx.guarded), *args, **kwargs)
    except Exception as exc:
        return b"", exc
    finally:
        _step_var.reset(token)
    # Not serializable: raised into the workflow, as in `call_sync_step`.
    data = encode_json(result)
    try:
        ctx.guarded(native.commit, data, JSON)
    except SqlError as exc:  # a deferred constraint, or the time is over
        return b"", exc
    return data, None


async def _run_async_step(
    ctx: RunContext,
    pos: StepPos,
    step: StepDef,
    args: tuple,
    kwargs: dict,
    args_print: bytes | None,
) -> Any:
    # The branch of the task that executes the step: with `gather(a(), b())`
    # that is not the branch that called it.
    branch = _branch_var.get() or ctx.main
    with branch.working():
        found = await asyncio.to_thread(ctx.lookup, pos, step.name, args_print)
    if found is not None:
        return recorded_value(found, step.name)
    while True:
        # Not `working` while it waits: the other branches go on meanwhile, and
        # when none can, the run is suspended.
        await wait_async(branch, pos, lambda: ctx.is_due(pos) or None, only_time=True)
        with branch.working():
            if ctx.should_stop():
                ctx.abandon_for_stop()
            result = await _execute_async_step(ctx, pos, step, args, kwargs, args_print)
            if not isinstance(result, NotYet):
                return result
            too_late = await asyncio.to_thread(ctx.report_not_yet, pos, step, result, args_print)
            if too_late is not None:
                raise too_late from result


async def _execute_async_step(
    ctx: RunContext,
    pos: StepPos,
    step: StepDef,
    args: tuple,
    kwargs: dict,
    args_print: bytes | None,
) -> Any:
    token = _step_var.set((ctx.workflow_id, pos, ctx.round))
    failure: Exception | None = None
    try:
        with ctx.record_step(pos, step.name) as recording:
            try:
                coro = step.fn(*args, **kwargs)
                if step.timeout is not None:
                    try:
                        result = await asyncio.wait_for(coro, step.timeout)
                    except TimeoutError as exc:
                        if str(exc):
                            raise
                        raise TimeoutError(
                            f"step {step.name!r} timed out after {step.timeout} s"
                        ) from None
                else:
                    result = await coro
            except Exception as exc:
                failure = exc
                _note_end(recording, exc)
    finally:
        _step_var.reset(token)
    if isinstance(failure, NotYet):
        return failure
    if failure is not None:
        err = await asyncio.to_thread(ctx.report_failure, pos, step, failure, args_print)
        raise err from failure
    data = encode_json(result)
    await asyncio.to_thread(ctx.record_ok, pos, step.name, data, args_print)
    return json.loads(data)


def call_async_step(step: StepDef, args: tuple, kwargs: dict) -> Any:
    branch = current_branch()
    if branch is None:
        return step.fn(*args, **kwargs)
    ctx = branch.run
    if not ctx.is_async:
        raise TypeError(
            f"async step {step.name!r} called from sync workflow {ctx.name!r}; "
            "make the workflow `async def` or the step a plain `def`"
        )
    # The position is taken at call time, so `gather(a(), b())` numbers the two
    # steps in call order, in the caller's branch. So is the fingerprint: the
    # caller may change the arguments before the coroutine starts.
    pos = branch.next_pos()
    return _run_async_step(ctx, pos, step, args, kwargs, step.fingerprint(args, kwargs))


def current_workflow_id() -> str:
    """ID of the current run, in workflow code or in a step (API.md section 12)."""
    step, branch = _step_var.get(), _branch_var.get()
    if step is not None:
        return step[0]
    if branch is None:
        raise NotInWorkflowError("current_workflow_id() can only be called in a running workflow")
    return branch.run.workflow_id


# --------------------------------------------------------------------------
# Sleep and helpers


def _sleep_branch(seconds: float, *, want_async: bool) -> Branch:
    if _step_var.get() is not None:
        raise NotInWorkflowError("belaydb.sleep cannot be called inside a step")
    branch = _branch_var.get()
    if branch is None:
        raise NotInWorkflowError("belaydb.sleep can only be called inside a running workflow")
    ctx = branch.run
    if ctx.is_async and not want_async:
        raise TypeError("use `await belaydb.sleep_async(...)` in an async workflow")
    if not ctx.is_async and want_async:
        raise TypeError("use `belaydb.sleep(...)` in a sync workflow")
    if isinstance(seconds, bool) or not isinstance(seconds, (int, float)):
        raise TypeError("seconds must be a number")
    if not math.isfinite(seconds) or seconds < 0:
        raise ValueError("seconds must be a finite number >= 0")
    return branch


def sleep(seconds: float) -> None:
    """Durable sleep in a sync workflow (API.md section 5)."""
    branch = _sleep_branch(seconds, want_async=False)
    branch.run.sleep_ms(branch.next_pos(), seconds_to_ms(seconds))


def idempotency_key() -> str:
    """Stable key for the current step of the current run (G4)."""
    cur = _step_var.get()
    if cur is None:
        raise NotInStepError("idempotency_key() can only be called inside a running step")
    workflow_id, pos, round_ = cur
    return _native.step_idempotency_key(workflow_id, pos.index, pos.branch, round_)


def continue_as_new(*args: Any, **kwargs: Any) -> NoReturn:
    """Call this workflow again from its beginning, as the same run but with
    these arguments and an empty history. Never returns (API.md section 20)."""
    branch = _branch_var.get()
    if branch is None or _step_var.get() is not None:
        raise NotInWorkflowError("continue_as_new() can only be called in the workflow itself")
    ctx = branch.run
    # Work of a branch that goes on would be lost with the round.
    if branch is not ctx.main or any(
        b is not ctx.main and not task.done() for task, b in ctx.tasks.items()
    ):
        raise BelayError(
            "continue_as_new() was called while a parallel branch is unfinished; "
            "await or cancel its task first, and call it in the workflow itself"
        )
    if ctx.fn is not None:
        # In this round it can still be repaired; the next one would begin
        # with arguments that never fit.
        # Not of what a decorator wraps: it may add or take away arguments.
        inspect.signature(ctx.fn, follow_wrapped=False).bind(*args, **kwargs)
    raise ctx.stop_with(_Continued(encode_json({"args": list(args), "kwargs": kwargs})))
