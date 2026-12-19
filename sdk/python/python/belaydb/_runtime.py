"""Per-run execution state and the step/sleep machinery (API.md sections 3, 5, 7, 10).

A running workflow has a :class:`RunContext` stored in a ``ContextVar``.
Context variables are per thread and per asyncio task, so the same code works
for sync workflows (one pool thread per run) and async workflows (one task per
run on the worker's loop).

Suspension, abandonment and divergence unwind workflow code with internal
exceptions that derive from ``BaseException``: user code that catches
``Exception`` must not be able to swallow them, or a suspended run would keep
executing without a lease.
"""

from __future__ import annotations

import asyncio
import contextvars
import json
import logging
import math
import threading
import unicodedata
from dataclasses import dataclass
from typing import Any, Callable

from belaydb import _native
from belaydb._errors import (
    BelayError,
    DivergenceError,
    LeaseLostError,
    NotFoundError,
    NotInStepError,
    NotInWorkflowError,
    StepError,
    StorageError,
)

log = logging.getLogger("belaydb")

JSON = "json"
SLEEP_ENCODING: str = _native.SLEEP_ENCODING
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


class _Abandoned(_RunInterrupt):
    """The run must stop with no further writes (lease lost, storage error, stop)."""


class _Diverged(_RunInterrupt):
    """Replay called a different step than the history has (G10)."""

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


_PRIORITY: dict[type, int] = {_Suspended: 0, _Abandoned: 1, _Diverged: 2}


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
    raise BelayError(f"cannot decode a payload with encoding {encoding!r}")


def failure_payload(exc: BaseException, attempts: int | None = None) -> dict[str, Any]:
    payload: dict[str, Any] = {"type": type(exc).__name__, "message": str(exc)}
    if attempts is not None:
        payload["attempts"] = attempts
    return payload


def split_failure(value: Any) -> tuple[str, str, int | None]:
    """(type, message, attempts) of a recorded failure payload, tolerantly."""
    if isinstance(value, dict):
        attempts = value.get("attempts")
        return (
            str(value.get("type", "Error")),
            str(value.get("message", "")),
            attempts if isinstance(attempts, int) else None,
        )
    return ("Error", str(value), None)


def validate_name(kind: str, name: str) -> str:
    if not isinstance(name, str):
        raise TypeError(f"{kind} name must be a str, got {type(name).__name__}")
    if not name or len(name.encode("utf-8")) > MAX_NAME_BYTES:
        raise ValueError(f"{kind} name must be 1-{MAX_NAME_BYTES} bytes, got {name!r}")
    if any(unicodedata.category(ch) == "Cc" for ch in name):
        raise ValueError(f"{kind} name must not contain control characters: {name!r}")
    return name


def seconds_to_ms(seconds: float) -> int:
    # Round up so a sleep or backoff is never shorter than asked.
    return int(math.ceil(seconds * 1000.0))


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


NO_RETRY = Retry(max_attempts=1, initial_backoff=0.0, max_backoff=0.0)


@dataclass(frozen=True)
class StepDef:
    fn: Callable[..., Any]
    name: str
    retry: Retry
    timeout: float | None
    is_async: bool


# --------------------------------------------------------------------------
# Run context


class RunContext:
    """State of one run being executed by a worker, shared with its renewal thread."""

    def __init__(self, engine: Any, lease: Any, *, is_async: bool) -> None:
        self.engine = engine
        self.workflow_id: str = lease.workflow_id
        self.name: str = lease.name
        self.is_async = is_async
        self._lease = lease
        self._lock = threading.Lock()
        self._next_index = 0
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

    def next_index(self) -> int:
        with self._lock:
            idx = self._next_index
            self._next_index += 1
            return idx

    # Every engine call made on behalf of workflow code goes through here, so
    # the error mapping of API.md section 6 is in one place.
    def call(self, method: str, *args: Any) -> Any:
        if self.dead or self.abandoned.is_set():
            raise self.stop_with(_Abandoned("run no longer owned by this worker"))
        try:
            return getattr(self.engine, method)(*args)
        except LeaseLostError:
            self.abandoned.set()
            log.info("lease lost; abandoning run %s", self.workflow_id)
            raise self.stop_with(_Abandoned("lease lost")) from None
        except DivergenceError as e:
            raise self.stop_with(_Diverged(str(e))) from None
        except StorageError as e:
            log.warning(
                "storage error in run %s (%s); abandoning it until its lease expires",
                self.workflow_id,
                e,
            )
            raise self.stop_with(_Abandoned("storage error")) from None
        except (NotFoundError, BelayError) as e:
            log.error("engine error in run %s (%s); abandoning it", self.workflow_id, e)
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

    def lookup(self, idx: int, name: str) -> tuple[bool, Any] | None:
        found = self.call("lookup_step", self.workflow_id, idx, name)
        if found is None:
            return None
        kind, data, encoding = found
        if encoding == SLEEP_ENCODING and name != SLEEP_STEP_NAME:
            raise self.stop_with(
                _Diverged(f"step {idx} of run {self.workflow_id!r} is a sleep, not {name!r}")
            )
        return (kind == "ok", decode_payload(bytes(data), encoding))

    def record_ok(self, idx: int, name: str, data: bytes) -> None:
        self.call("record_step", self.lease, idx, name, "ok", data, JSON)

    def report_failure(self, idx: int, step: StepDef, exc: BaseException) -> StepError:
        """Report a failed execution. Suspends (raises) or returns the StepError."""
        policy = step.retry
        # The engine does not return a step's attempt count on lookup, so the
        # recorded failure carries it: on give-up the count is max_attempts
        # (the engine gives up exactly when failures reach max_attempts).
        payload = failure_payload(exc, attempts=policy.max_attempts)
        kind, count, _wake = self.call(
            "fail_step",
            self.lease,
            idx,
            step.name,
            encode_json(payload),
            JSON,
            policy.max_attempts,
            seconds_to_ms(policy.initial_backoff),
            seconds_to_ms(policy.max_backoff),
        )
        if kind == "retry":
            log.debug("step %s of run %s failed; retry scheduled", idx, self.workflow_id)
            self.suspend()
        return StepError(step.name, payload["type"], payload["message"], count)

    def sleep_ms(self, idx: int, ms: int) -> None:
        wake = self.call("sleep", self.lease, idx, SLEEP_STEP_NAME, ms)
        if wake is not None:
            self.suspend()


_run_var: contextvars.ContextVar[RunContext | None] = contextvars.ContextVar(
    "belaydb_run", default=None
)
# (workflow_id, step index) while a step function executes.
_step_var: contextvars.ContextVar[tuple[str, int] | None] = contextvars.ContextVar(
    "belaydb_step", default=None
)


def current_run() -> RunContext | None:
    """The run executing in this thread/task, unless inside a step."""
    if _step_var.get() is not None:
        return None
    return _run_var.get()


def recorded_value(ok: bool, value: Any, step_name: str) -> Any:
    if ok:
        return value
    etype, message, attempts = split_failure(value)
    raise StepError(step_name, etype, message, attempts)


# --------------------------------------------------------------------------
# Step execution


def call_sync_step(step: StepDef, args: tuple, kwargs: dict) -> Any:
    ctx = current_run()
    if ctx is None:
        # Outside a workflow (or nested in a step): a plain function call.
        return step.fn(*args, **kwargs)
    idx = ctx.next_index()
    found = ctx.lookup(idx, step.name)
    if found is not None:
        return recorded_value(found[0], found[1], step.name)
    if ctx.should_stop():
        ctx.abandon_for_stop()
    token = _step_var.set((ctx.workflow_id, idx))
    try:
        result = step.fn(*args, **kwargs)
    except Exception as exc:
        failure: Exception | None = exc
    else:
        failure = None
    finally:
        _step_var.reset(token)
    if failure is not None:
        err = ctx.report_failure(idx, step, failure)
        raise err from failure
    # A non-serializable result raises TypeError into the workflow, and
    # nothing is recorded (API.md section 3).
    data = encode_json(result)
    ctx.record_ok(idx, step.name, data)
    return json.loads(data)


async def _run_async_step(ctx: RunContext, idx: int, step: StepDef, args: tuple, kwargs: dict) -> Any:
    found = await asyncio.to_thread(ctx.lookup, idx, step.name)
    if found is not None:
        return recorded_value(found[0], found[1], step.name)
    if ctx.should_stop():
        ctx.abandon_for_stop()
    token = _step_var.set((ctx.workflow_id, idx))
    failure: Exception | None = None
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
    finally:
        _step_var.reset(token)
    if failure is not None:
        err = await asyncio.to_thread(ctx.report_failure, idx, step, failure)
        raise err from failure
    data = encode_json(result)
    await asyncio.to_thread(ctx.record_ok, idx, step.name, data)
    return json.loads(data)


def call_async_step(step: StepDef, args: tuple, kwargs: dict) -> Any:
    ctx = current_run()
    if ctx is None:
        return step.fn(*args, **kwargs)
    if not ctx.is_async:
        raise TypeError(
            f"async step {step.name!r} called from sync workflow {ctx.name!r}; "
            "make the workflow `async def` or the step a plain `def`"
        )
    # The position is taken at call time, so concurrent calls
    # (asyncio.gather) get positions in call order, deterministically.
    idx = ctx.next_index()
    return _run_async_step(ctx, idx, step, args, kwargs)


# --------------------------------------------------------------------------
# Sleep and helpers


def _sleep_ctx(seconds: float, *, want_async: bool) -> RunContext:
    if _step_var.get() is not None:
        raise NotInWorkflowError("belaydb.sleep cannot be called inside a step")
    ctx = _run_var.get()
    if ctx is None:
        raise NotInWorkflowError("belaydb.sleep can only be called inside a running workflow")
    if ctx.is_async and not want_async:
        raise TypeError("use `await belaydb.sleep_async(...)` in an async workflow")
    if not ctx.is_async and want_async:
        raise TypeError("use `belaydb.sleep(...)` in a sync workflow")
    if isinstance(seconds, bool) or not isinstance(seconds, (int, float)):
        raise TypeError("seconds must be a number")
    if math.isnan(seconds) or seconds < 0:
        raise ValueError("seconds must be >= 0")
    return ctx


def sleep(seconds: float) -> None:
    """Durable sleep in a sync workflow (API.md section 5)."""
    ctx = _sleep_ctx(seconds, want_async=False)
    idx = ctx.next_index()
    ctx.sleep_ms(idx, seconds_to_ms(seconds))


async def sleep_async(seconds: float) -> None:
    """Durable sleep in an async workflow: ``await belaydb.sleep_async(s)``."""
    ctx = _sleep_ctx(seconds, want_async=True)
    idx = ctx.next_index()
    await asyncio.to_thread(ctx.sleep_ms, idx, seconds_to_ms(seconds))


def idempotency_key() -> str:
    """Stable key for the current step of the current run (G4)."""
    cur = _step_var.get()
    if cur is None:
        raise NotInStepError("idempotency_key() can only be called inside a running step")
    workflow_id, idx = cur
    return _native.step_idempotency_key(workflow_id, idx)
