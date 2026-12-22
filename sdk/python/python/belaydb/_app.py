"""`App`, decorators and run handles (API.md sections 2-4)."""

from __future__ import annotations

import contextlib
import datetime
import functools
import inspect
import math
import os
import threading
import time
import uuid
import warnings
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any, Callable, Concatenate, Literal, NamedTuple, ParamSpec, TypeVar

from belaydb import _native
from belaydb._errors import (
    BelayError,
    DurabilityWarning,
    InputMismatchWarning,
    NotFoundError,
    StorageError,
    WorkflowCancelledError,
    WorkflowConflictError,
    WorkflowFailedError,
)
from belaydb._runtime import (
    _WORKFLOW_ATTR,
    JSON,
    NO_RETRY,
    Retry,
    StepDef,
    call_async_step,
    call_sync_step,
    call_transaction_step,
    current_branch,
    decode_payload,
    encode_json,
    seconds_to_ms,
    split_failure,
    validate_name,
    workflow_def,
)
from belaydb._telemetry import OpenTelemetry, Telemetry
from belaydb._transactions import SqlParams, SqlResult, Transaction

F = TypeVar("F", bound=Callable[..., Any])
P = ParamSpec("P")
R = TypeVar("R")

_STEP_ATTR = "__belaydb_step__"


@dataclass(frozen=True)
class WorkflowDef:
    fn: Callable[..., Any]
    name: str
    is_async: bool
    app_id: int


class StepRecord(NamedTuple):
    """One recorded step of a run (API.md section 4)."""

    index: int
    name: str
    ok: bool
    value: Any
    # Parallel branch the step ran in; "" is the run's main line.
    branch: str = ""


class ScheduleInfo(NamedTuple):
    """A stored schedule (API.md section 19). Times are in UTC."""

    name: str
    workflow: str
    cron: str
    timezone: str
    queue: str | None
    max_delay: float | None
    next_at: datetime.datetime
    last_at: datetime.datetime | None


_EPOCH = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)


def _utc(ms: int) -> datetime.datetime:
    # `fromtimestamp` goes through a float and, on Windows, a narrower range.
    return _EPOCH + datetime.timedelta(milliseconds=ms)


def _check_count(what: str, value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{what} must be an int")
    if not 1 <= value < 2**32:
        raise ValueError(f"{what} must be at least 1")
    return value


def _check_seconds(name: str, value: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{name} must be a number of seconds")
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a finite number > 0")
    return float(value)


# Room for a cut-off error message (see `failure_payload`) in any encoding.
_MIN_PAYLOAD_LIMIT = 128 * 1024


def _check_int(name: str, value: int, low: int, high: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be an int")
    if not low <= value <= high:
        raise ValueError(f"{name} must be between {low} and {high}")
    return value


def _refuse_in_workflow(what: str, why: str) -> None:
    if current_branch() is not None:
        raise RuntimeError(f"{what} can't be used in workflow code, only in a step: {why}")


class App:
    """A belaydb application over one database file (API.md section 2)."""

    def __init__(
        self,
        path: str | os.PathLike[str],
        *,
        lease_seconds: float = 30.0,
        synchronous: Literal["full", "normal"] = "full",
        clock: _native.ManualClock | None = None,
        max_recoveries: int = 20,
        max_payload_bytes: int = 2 * 1024 * 1024,
        transaction_timeout: float = 4.0,
        retention: float | None = None,
        telemetry: bool = False,
    ) -> None:
        lease_seconds = _check_seconds("lease_seconds", lease_seconds)
        self.lease_seconds = lease_seconds
        self._lease_ms = max(1, round(lease_seconds * 1000))
        self._retention_ms = (
            None if retention is None else seconds_to_ms(_check_seconds("retention", retention))
        )
        if not isinstance(telemetry, bool):
            raise TypeError("telemetry must be a bool")
        self._telemetry = OpenTelemetry() if telemetry else Telemetry()
        self._engine_obj: _native.Engine | None = _native.Engine(
            os.fspath(path),
            lease_ms=self._lease_ms,
            synchronous=synchronous,
            clock=clock,
            max_recoveries=_check_int("max_recoveries", max_recoveries, 0, 0xFFFF_FFFF),
            max_payload_bytes=_check_int(
                "max_payload_bytes", max_payload_bytes, _MIN_PAYLOAD_LIMIT, 1_000_000_000
            ),
            max_transaction_ms=seconds_to_ms(
                _check_seconds("transaction_timeout", transaction_timeout)
            ),
        )
        self._pid = os.getpid()
        self._lock = threading.Lock()
        # Workers running now, and the engine that the last of them closes.
        self._workers = 0
        self._closing: _native.Engine | None = None
        self._workflows: dict[str, WorkflowDef] = {}
        # Workflow names this App does not define, and their run ids, seen
        # by its workers (API.md section 6: released, never executed here).
        self._skip_names: set[str] = set()
        self._skip_ids: set[str] = set()
        for message in self._engine_obj.warnings:
            warnings.warn(message, DurabilityWarning, stacklevel=2)

    # --- lifecycle

    @property
    def _engine(self) -> _native.Engine:
        engine = self._engine_obj
        if engine is None:
            raise BelayError("this App is closed")
        if os.getpid() != self._pid:
            # The engine refuses too; checking here as well makes run_worker
            # raise instead of treating it as a database error to retry.
            raise StorageError(
                "this App was opened before the process was forked; open a new App in the "
                "child process"
            )
        return engine

    def close(self) -> None:
        """Close the file. Further use of this App raises BelayError.

        While a worker is still running, the file stays open until it ends.
        """
        with self._lock:
            engine, self._engine_obj = self._engine_obj, None
            if engine is None:
                return
            if self._workers:
                self._closing = engine
                return
        # Not left to the garbage collector: finished runs and tracebacks can
        # refer to the engine for a long time.
        engine.close()

    def _worker_started(self) -> _native.Engine:
        with self._lock:
            engine = self._engine  # raises BelayError if the App is closed
            self._workers += 1
            return engine

    def _worker_ended(self) -> None:
        with self._lock:
            self._workers -= 1
            if self._workers or self._closing is None:
                return
            engine, self._closing = self._closing, None
        engine.close()

    def __enter__(self) -> App:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # --- decorators

    def workflow(self, name: str | None = None) -> Callable[[F], F]:
        if callable(name):
            raise TypeError("use @app.workflow() with parentheses")

        def decorate(fn: F) -> F:
            if not callable(fn):
                raise TypeError("@app.workflow() decorates a function")
            wf_name = validate_name("workflow", name if name is not None else fn.__qualname__)
            is_async = inspect.iscoroutinefunction(fn)
            if is_async:

                @functools.wraps(fn)
                async def wrapper(*args: Any, **kwargs: Any) -> Any:
                    # Called directly: plain code (API.md section 11).
                    return await fn(*args, **kwargs)

            else:

                @functools.wraps(fn)
                def wrapper(*args: Any, **kwargs: Any) -> Any:
                    return fn(*args, **kwargs)

            definition = WorkflowDef(fn=fn, name=wf_name, is_async=is_async, app_id=id(self))
            with self._lock:
                if wf_name in self._workflows:
                    raise ValueError(f"a workflow named {wf_name!r} is already defined in this App")
                self._workflows[wf_name] = definition
            setattr(wrapper, _WORKFLOW_ATTR, definition)
            return wrapper  # type: ignore[return-value]

        return decorate

    def step(
        self,
        name: str | None = None,
        retry: Retry | None = None,
        timeout: float | None = None,
        check_args: bool = True,
    ) -> Callable[[F], F]:
        if callable(name):
            raise TypeError("use @app.step() with parentheses")
        if not isinstance(check_args, bool):
            raise TypeError("check_args must be True or False")
        if retry is not None and not isinstance(retry, Retry):
            raise TypeError("retry must be a belaydb.Retry")
        if timeout is not None:
            timeout = _check_seconds("timeout", timeout)

        def decorate(fn: F) -> F:
            if not callable(fn):
                raise TypeError("@app.step() decorates a function")
            step_name = validate_name("step", name if name is not None else fn.__qualname__)
            is_async = inspect.iscoroutinefunction(fn)
            if timeout is not None and not is_async:
                raise TypeError(
                    "timeout= is only supported on async def steps: a thread cannot be "
                    "interrupted, and letting it run on would hide side effects"
                )
            try:
                signature = inspect.signature(fn)
            except (TypeError, ValueError):  # some functions written in C
                signature = None
            definition = StepDef(
                fn=fn,
                name=step_name,
                retry=retry if retry is not None else NO_RETRY,
                timeout=timeout,
                is_async=is_async,
                check_args=check_args,
                signature=signature,
            )
            if is_async:

                @functools.wraps(fn)
                def wrapper(*args: Any, **kwargs: Any) -> Any:
                    return call_async_step(definition, args, kwargs)

                # The wrapper returns a coroutine but is a plain function (so
                # misuse from a sync workflow fails at the call); say so to
                # inspect.iscoroutinefunction.
                mark = getattr(inspect, "markcoroutinefunction", None)
                if mark is not None:
                    wrapper = mark(wrapper)
            else:

                @functools.wraps(fn)
                def wrapper(*args: Any, **kwargs: Any) -> Any:
                    return call_sync_step(definition, args, kwargs)

            setattr(wrapper, _STEP_ATTR, definition)
            return wrapper  # type: ignore[return-value]

        return decorate

    def transaction_step(
        self,
        name: str | None = None,
        retry: Retry | None = None,
        check_args: bool = True,
    ) -> Callable[[Callable[Concatenate[Transaction, P], R]], Callable[P, R]]:
        """A step whose SQL and result are committed together (API.md section 15)."""
        if callable(name):
            raise TypeError("use @app.transaction_step() with parentheses")
        if not isinstance(check_args, bool):
            raise TypeError("check_args must be True or False")
        if retry is not None and not isinstance(retry, Retry):
            raise TypeError("retry must be a belaydb.Retry")

        def decorate(fn: Callable[Concatenate[Transaction, P], R]) -> Callable[P, R]:
            if not callable(fn):
                raise TypeError("@app.transaction_step() decorates a function")
            step_name = validate_name("step", name if name is not None else fn.__qualname__)
            if inspect.iscoroutinefunction(fn):
                raise TypeError(
                    "a transaction step must be a plain `def`: while it waits for something "
                    "else, nobody can write to the database"
                )
            signature = inspect.signature(fn)
            params = list(signature.parameters.values())
            if not params or params[0].kind not in (
                inspect.Parameter.POSITIONAL_ONLY,
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
            ):
                raise TypeError("a transaction step gets the transaction as its first parameter")
            # What the caller passes: without the transaction.
            signature = signature.replace(parameters=params[1:])
            definition = StepDef(
                fn=fn,
                name=step_name,
                retry=retry if retry is not None else NO_RETRY,
                timeout=None,
                is_async=False,
                check_args=check_args,
                signature=signature,
            )

            @functools.wraps(fn)
            def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
                return call_transaction_step(definition, lambda: self._engine, args, kwargs)

            wrapper.__signature__ = signature  # type: ignore[attr-defined]
            setattr(wrapper, _STEP_ATTR, definition)
            return wrapper

        return decorate

    # --- the user's own SQL (API.md section 15)

    @contextlib.contextmanager
    def transaction(self) -> Iterator[Transaction]:
        """A write transaction outside workflow code: commits at the end of the
        block, or undoes everything if the block raises."""
        _refuse_in_workflow("app.transaction", "it would run again on every replay")
        native = self._engine.begin_transaction()
        try:
            yield Transaction(native)
            native.commit(b"", JSON)
        finally:
            native.rollback()  # does nothing after a commit

    def query(self, sql: str, params: SqlParams = ()) -> SqlResult:
        """Run one statement that only reads."""
        _refuse_in_workflow("app.query", "a replay could read something else")
        return SqlResult(self._engine.query(sql, params))

    def _workflow_def(self, name: str) -> WorkflowDef | None:
        with self._lock:
            return self._workflows.get(name)

    # --- starting and observing

    def start(
        self,
        workflow_fn: Callable[..., Any],
        /,
        *args: Any,
        workflow_id: str | None = None,
        queue: str | None = None,
        **kwargs: Any,
    ) -> WorkflowHandle:
        definition: WorkflowDef = workflow_def(workflow_fn, "app.start")
        if queue is not None and not isinstance(queue, str):
            raise TypeError("queue must be a str")
        if workflow_id is None:
            workflow_id = str(uuid.uuid4())
        elif not isinstance(workflow_id, str):
            raise TypeError("workflow_id must be a str")
        data = encode_json({"args": list(args), "kwargs": kwargs})
        started, name, _status, same_input = self._engine.start_workflow(
            workflow_id, definition.name, data, JSON, queue
        )
        if not started and name != definition.name:
            raise WorkflowConflictError(workflow_id, name, definition.name)
        if not started and not same_input:
            warnings.warn(
                f"workflow {workflow_id!r} was already started with different input; "
                "the new input is ignored",
                InputMismatchWarning,
                stacklevel=2,
            )
        return WorkflowHandle(self, workflow_id)

    def handle(self, workflow_id: str) -> WorkflowHandle:
        if not isinstance(workflow_id, str):
            raise TypeError("workflow_id must be a str")
        return WorkflowHandle(self, workflow_id)

    def send(
        self,
        workflow_id: str,
        value: Any,
        *,
        topic: str = "default",
        idempotency_key: str | None = None,
    ) -> bool:
        """Send a message to a run from outside workflows (API.md section 12)."""
        if current_branch() is not None:
            raise RuntimeError(
                "use belaydb.send in workflow code: app.send would send again on every replay"
            )
        for what, text in (("workflow_id", workflow_id), ("topic", topic)):
            if not isinstance(text, str):
                raise TypeError(f"{what} must be a str")
        return bool(
            self._engine.send(workflow_id, topic, encode_json(value), JSON, idempotency_key)
        )

    def queue(
        self,
        name: str,
        *,
        max_running: int | None = None,
        rate: tuple[int, float] | None = None,
    ) -> None:
        """Create a queue or replace its limits (API.md section 14)."""
        validate_name("queue", name)
        if max_running is not None:
            max_running = _check_count("max_running", max_running)
        limit = None
        if rate is not None:
            count, seconds = rate
            limit = (
                _check_count("rate", count),
                max(1, seconds_to_ms(_check_seconds("rate period", seconds))),
            )
        self._engine.set_queue(name, max_running, limit)

    def schedule(
        self,
        name: str,
        cron: str,
        workflow_fn: Callable[..., Any],
        /,
        *args: Any,
        timezone: str = "UTC",
        queue: str | None = None,
        max_delay: float | None = None,
        **kwargs: Any,
    ) -> None:
        """Start a workflow at the times of a cron expression (API.md section 19).

        Creates the schedule `name` or replaces it. It is stored in the
        database: leaving out this call later does not end it, `unschedule` does.
        """
        _refuse_in_workflow("app.schedule", "it would be defined again on every replay")
        validate_name("schedule", name)
        definition: WorkflowDef = workflow_def(workflow_fn, "app.schedule")
        for what, value in (("cron", cron), ("timezone", timezone), ("queue", queue)):
            if not isinstance(value, str) and not (what == "queue" and value is None):
                raise TypeError(f"{what} must be a str")
        delay = None
        if max_delay is not None:
            delay = max(1, seconds_to_ms(_check_seconds("max_delay", max_delay)))
        data = encode_json({"args": list(args), "kwargs": kwargs})
        self._engine.set_schedule(
            name, cron, definition.name, data, JSON, timezone, queue, delay
        )

    def unschedule(self, name: str) -> bool:
        """Delete a schedule. Its runs stay. False if there is none of this name."""
        _refuse_in_workflow("app.unschedule", "a replay would do it again")
        validate_name("schedule", name)
        return self._engine.remove_schedule(name)

    def schedules(self) -> list[ScheduleInfo]:
        """All schedules in the database, by name."""
        _refuse_in_workflow("app.schedules", "a replay could read something else")
        return [
            ScheduleInfo(
                name=s["name"],
                workflow=s["workflow"],
                cron=s["cron"],
                timezone=s["timezone"],
                queue=s["queue"],
                max_delay=None if s["max_delay_ms"] is None else s["max_delay_ms"] / 1000,
                next_at=_utc(s["next_at_ms"]),
                last_at=None if s["last_at_ms"] is None else _utc(s["last_at_ms"]),
            )
            for s in self._engine.schedules()
        ]

    def prune(self, *, older_than: float, failed: bool = False) -> int:
        """Delete runs that finished at least `older_than` seconds ago.

        Returns how many. This can't be undone (API.md section 16).
        """
        _refuse_in_workflow("app.prune", "it would delete again on every replay")
        if older_than != 0:
            older_than = _check_seconds("older_than", older_than)
        elif isinstance(older_than, bool):
            raise TypeError("older_than must be a number of seconds")
        if not isinstance(failed, bool):
            raise TypeError("failed must be a bool")
        deleted, more = 0, True
        while more:
            runs, more = self._engine.prune(seconds_to_ms(older_than), failed)
            deleted += runs
        return deleted

    # --- workers

    def run_worker(
        self,
        *,
        concurrency: int = 4,
        poll_interval: float = 1.0,
        until_idle: bool = False,
        stop: threading.Event | None = None,
    ) -> None:
        from belaydb._worker import Worker

        Worker(
            self,
            concurrency=concurrency,
            poll_interval=poll_interval,
            until_idle=until_idle,
            stop=stop,
        ).run()


class WorkflowHandle:
    """A reference to one run by id (API.md section 4)."""

    def __init__(self, app: App, workflow_id: str) -> None:
        self._app = app
        self.workflow_id = workflow_id

    def __repr__(self) -> str:
        return f"WorkflowHandle({self.workflow_id!r})"

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, WorkflowHandle):
            return NotImplemented
        return self._app is other._app and self.workflow_id == other.workflow_id

    def __hash__(self) -> int:
        return hash(self.workflow_id)

    def _info(self) -> dict[str, Any]:
        info = self._app._engine.get(self.workflow_id)
        if info is None:
            raise NotFoundError(f"unknown workflow id {self.workflow_id!r}")
        return info

    def status(self) -> str:
        return str(self._info()["status"])

    def result(self, timeout: float | None = None, poll_interval: float = 0.1) -> Any:
        if timeout is not None and (not isinstance(timeout, (int, float)) or timeout < 0):
            raise ValueError("timeout must be a number >= 0 or None")
        poll_interval = _check_seconds("poll_interval", poll_interval)
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            info = self._info()
            status = info["status"]
            if status == "completed":
                _kind, data, encoding = info["outcome"]
                return decode_payload(bytes(data), encoding)
            if status == "failed":
                _kind, data, encoding = info["outcome"]
                try:
                    value = decode_payload(bytes(data), encoding)
                except (BelayError, ValueError):
                    value = {"type": "Error", "message": ""}
                etype, message = split_failure(value)
                raise WorkflowFailedError(etype, message, self.workflow_id)
            if status == "cancelled":
                raise WorkflowCancelledError(self.workflow_id)
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(
                        f"workflow {self.workflow_id!r} not finished after {timeout} s"
                    )
                time.sleep(min(poll_interval, remaining))
            else:
                time.sleep(poll_interval)

    def send(
        self, value: Any, *, topic: str = "default", idempotency_key: str | None = None
    ) -> bool:
        """Send the run a message (API.md section 12)."""
        return self._app.send(
            self.workflow_id, value, topic=topic, idempotency_key=idempotency_key
        )

    def cancel(self) -> None:
        self._app._engine.cancel(self.workflow_id)

    def retry(self) -> None:
        """Run a failed run again from where it failed (API.md section 4)."""
        self._app._engine.retry_failed(self.workflow_id)

    def history(self) -> list[StepRecord]:
        engine = self._app._engine
        if engine.get(self.workflow_id) is None:
            raise NotFoundError(f"unknown workflow id {self.workflow_id!r}")
        records = []
        for index, name, kind, data, encoding, branch in engine.history(self.workflow_id):
            value = decode_payload(bytes(data), encoding)
            ok = kind == "ok"
            if not ok:
                etype, message = split_failure(value)
                value = {"type": etype, "message": message}
            records.append(StepRecord(index, name, ok, value, branch))
        return records


__all__ = ["App", "StepRecord", "WorkflowHandle"]
