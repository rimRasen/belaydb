"""The worker loop (API.md section 6).

Threads of one worker:

- the caller's thread: claims runs, dispatches them, waits when idle;
- a pool of ``concurrency`` threads for sync workflows;
- one thread running an asyncio loop for async workflows (started lazily);
- a lease-renewal thread.

Engine calls are thread-safe and release the GIL, so all of them may call the
engine concurrently.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextvars
import logging
import math
import threading
import time
from typing import TYPE_CHECKING, Any

from belaydb import _native
from belaydb._errors import (
    BelayError,
    DatabaseReplacedError,
    LeaseLostError,
    NotFoundError,
    PayloadTooLargeError,
    StorageError,
)
from belaydb._log import emit, run_fields
from belaydb._runtime import (
    JSON,
    RunContext,
    _Abandoned,
    _branch_var,
    _Continued,
    _Diverged,
    _RunInterrupt,
    _Suspended,
    branch_task_factory,
    encode_json,
    failure_payload,
)

if TYPE_CHECKING:
    from belaydb._app import App, WorkflowDef

# Shortest idle wait, so a due-but-unclaimable run cannot make the loop spin.
_MIN_WAIT = 0.005
# How often a worker looks for old runs, with the App option `retention`.
_PRUNE_INTERVAL = 60.0
# Longest uninterrupted wait while a `stop` event is being watched.
_STOP_POLL = 0.05


class _Outcome:
    """What to do with a run once its code has stopped executing."""

    __slots__ = ("action", "data", "error_type", "kind")

    def __init__(
        self, action: str, kind: str = "", data: bytes = b"", error_type: str = ""
    ) -> None:
        self.action = action  # "complete" | "continue" | "suspended" | "abandon"
        self.kind = kind
        self.data = data
        self.error_type = error_type


def _failed(error_type: str, message: str) -> _Outcome:
    payload = {"type": error_type, "message": message}
    return _Outcome("complete", "err", encode_json(payload), error_type)


def _interrupt_of(exc: BaseException) -> BaseException | None:
    """The internal interrupt carried by `exc`, also inside exception groups
    (asyncio.TaskGroup wraps child failures). Divergence wins over abandon,
    abandon over suspension."""
    if isinstance(exc, _RunInterrupt):
        return exc
    if isinstance(exc, BaseExceptionGroup):
        for kind in (_Diverged, _Abandoned, _Continued, _Suspended):
            sub = exc.subgroup(kind)
            if sub is not None:
                return _first_leaf(sub)
    return None


def _first_leaf(group: BaseExceptionGroup) -> BaseException:
    exc: BaseException = group
    while isinstance(exc, BaseExceptionGroup):
        exc = exc.exceptions[0]
    return exc


def _classify(ctx: RunContext, exc: BaseException | None, result: Any) -> _Outcome:
    # Why the SDK stopped the run, if it did, decides first: workflow code
    # may have swallowed the interrupt (bare `except:`).
    interrupt: BaseException | None = ctx.interrupt
    if interrupt is None and exc is not None:
        interrupt = _interrupt_of(exc)
    if isinstance(interrupt, _Suspended):
        return _Outcome("suspended")
    if isinstance(interrupt, _Abandoned):
        return _Outcome("abandon")
    if isinstance(interrupt, _Diverged):
        # The run cannot make progress with this code (API.md section 6).
        emit(
            logging.WARNING,
            "run_diverged",
            "run %s diverged from its history: %s",
            ctx.workflow_id,
            interrupt.message,
            **run_fields(ctx.lease),
            error=interrupt.message,
        )
        return _failed("DivergenceError", interrupt.message)
    if exc is None or isinstance(interrupt, _Continued):
        # The code of the run has ended, so only this check may ask again.
        ctx.dead = False
        try:
            ctx.check_nothing_dropped()
        except _RunInterrupt as e:
            return _classify(ctx, e, None)
        if isinstance(interrupt, _Continued):
            return _Outcome("continue", data=interrupt.data)
        try:
            return _Outcome("complete", "ok", encode_json(result))
        except (TypeError, ValueError) as e:
            return _failed(type(e).__name__, str(e))
    # Also SystemExit, KeyboardInterrupt and CancelledError. Workflow code runs
    # on the worker's own threads, where Ctrl-C never arrives, and the worker
    # cancels nothing before its runs have ended: so the code itself raised it
    # and would again. Giving the run back would repeat it without end
    # (DECISIONS D169).
    return _Outcome("complete", "err", encode_json(failure_payload(exc)), type(exc).__name__)


def _decode_input(lease: Any) -> tuple[list[Any], dict[str, Any]]:
    import json

    data = lease.input
    if data is None:
        return [], {}
    if lease.input_encoding != JSON:
        raise TypeError(f"workflow input has encoding {lease.input_encoding!r}, not 'json'")
    value = json.loads(bytes(data).decode("utf-8"))
    if not isinstance(value, dict):
        raise TypeError("workflow input must be a JSON object with 'args' and 'kwargs'")
    args = value.get("args", [])
    kwargs = value.get("kwargs", {})
    if not isinstance(args, list) or not isinstance(kwargs, dict):
        raise TypeError("workflow input must be a JSON object with 'args' and 'kwargs'")
    return args, kwargs


def _report_exception(loop: asyncio.AbstractEventLoop, context: dict[str, Any]) -> None:
    """Exception handler of the worker's loop: asyncio's own, but silent about
    branches that belaydb stopped. Workflow code need not await every task it
    creates, and asyncio would log our signal as an error at some later time."""
    exc = context.get("exception")
    if isinstance(exc, BaseExceptionGroup):
        # A TaskGroup in the branch wraps the signal.
        exc = exc.split(_RunInterrupt)[1]
        if exc is None:
            return
    if not isinstance(exc, _RunInterrupt):
        loop.default_exception_handler(context)


async def _cancel_leftovers() -> None:
    """Cancel what is still running on this loop: branches of runs that were
    suspended or abandoned. Their results could not be recorded any more, and
    stopping the loop under them would print "Task was destroyed" errors."""
    tasks = asyncio.all_tasks() - {asyncio.current_task()}
    for task in tasks:
        task.cancel()
    # A step may ignore cancellation; don't let it block shutdown for long.
    if tasks:
        await asyncio.wait(tasks, timeout=5.0)


class Worker:
    def __init__(
        self,
        app: App,
        *,
        concurrency: int,
        poll_interval: float,
        until_idle: bool,
        stop: threading.Event | None,
    ) -> None:
        if isinstance(concurrency, bool) or not isinstance(concurrency, int) or concurrency < 1:
            raise ValueError("concurrency must be an int >= 1")
        if (
            isinstance(poll_interval, bool)
            or not isinstance(poll_interval, (int, float))
            or not poll_interval > 0
        ):
            raise ValueError("poll_interval must be a number > 0")
        self.app = app
        self.engine = app._engine  # raises BelayError if the App is closed
        self.concurrency = concurrency
        self.poll_interval = float(poll_interval)
        self.until_idle = until_idle
        self.stop = stop
        self.worker_id = _native.random_worker_id()
        self._lock = threading.Lock()
        # Keyed by execution, not by run id: after a lease expires this worker
        # can claim a run again while its old execution is still inside a
        # step. Each must be renewed and counted on its own (DECISIONS D100).
        self._running: dict[RunContext, concurrent.futures.Future[None]] = {}
        self._changed = threading.Event()
        self._shutdown = threading.Event()
        self._pool: concurrent.futures.ThreadPoolExecutor | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._loop_thread: threading.Thread | None = None
        self._renewer: threading.Thread | None = None
        # Runs of workflows this App does not define, and those names, shared
        # by all workers of the App. Such a run is released at once and never
        # executed here.
        self._skip_ids: set[str] = app._skip_ids
        self._skip_names: set[str] = app._skip_names
        # When to look for old runs next, in real time. Never without `retention`.
        self._prune_at = math.inf if app._retention_ms is None else 0.0

    # ------------------------------------------------------------------ main

    def run(self) -> None:
        self.app._worker_started()
        try:
            self._run()
        finally:
            self.app._worker_ended()

    def _run(self) -> None:
        self._emit(logging.INFO, "worker_started", "worker %s started", self.worker_id)
        self._renewer = threading.Thread(
            target=self._renew_loop, name=f"belaydb-renew-{self.worker_id[:8]}", daemon=True
        )
        self._renewer.start()
        try:
            self._main_loop()
        finally:
            self._finish_all()
            self._emit(logging.INFO, "worker_stopped", "worker %s stopped", self.worker_id)

    def _emit(self, level: int, event: str, message: str, *args: Any, **fields: Any) -> None:
        emit(level, event, message, *args, worker_id=self.worker_id, **fields)

    def _stopped(self) -> bool:
        return self.stop is not None and self.stop.is_set()

    def _main_loop(self) -> None:
        while not self._stopped():
            self._changed.clear()
            self._prune()
            with self._lock:
                free = self.concurrency - len(self._running)
                executing = len(self._running)
            claimed = 0
            newly_skipped = False
            if free > 0:
                try:
                    # Ask for extra leases to cover runs this worker skips
                    # (oldest-first claiming would otherwise starve ours).
                    leases, given_up = self.engine.claim_reporting(
                        self.worker_id, free + len(self._skip_ids)
                    )
                except DatabaseReplacedError:
                    raise  # for good: asking again can't help (D161)
                except StorageError as e:
                    self._emit(
                        logging.WARNING,
                        "claim_failed",
                        "claim failed (%s); retrying after poll_interval",
                        e,
                        error=str(e),
                    )
                    self._wait(self.poll_interval)
                    continue
                for workflow_id, workflow in given_up:
                    self._emit(
                        logging.ERROR,
                        "run_given_up",
                        "run %s failed: its worker died or stalled too many times in a row "
                        "without finishing a step",
                        workflow_id,
                        workflow_id=workflow_id,
                        workflow=workflow,
                    )
                for lease in leases:
                    if claimed < free and lease.workflow_id not in self._skip_ids:
                        if self._dispatch(lease):
                            claimed += 1
                        else:
                            newly_skipped = True
                    else:
                        # A run we skip, or more leases than free slots (the
                        # extra asked for skipped runs): hand it straight back.
                        self._give_back(lease)
            if claimed or newly_skipped:
                # Newly skipped runs took slots of this claim: claim again at
                # once with a larger limit.
                continue
            if free == 0:
                # Nothing can be claimed before a run ends, which sets
                # `_changed`. Deadlines don't matter until then.
                self._wait(self.poll_interval)
                continue
            now = self.engine.now_ms()
            try:
                wake = self.engine.next_wake_at()
            except DatabaseReplacedError:
                raise
            except StorageError as e:
                self._emit(
                    logging.WARNING,
                    "claim_failed",
                    "reading deadlines failed (%s); retrying after poll_interval",
                    e,
                    error=str(e),
                )
                self._wait(self.poll_interval)
                continue
            if self.until_idle and executing == 0:
                if wake is None or wake > now:
                    if time.monotonic() < self._prune_at:
                        return
                    continue  # old runs are left to delete
                # A deadline is due but nothing was claimable yet: look again soon.
                self._wait(_MIN_WAIT)
                continue
            timeout = self.poll_interval
            if wake is not None:
                timeout = min(timeout, max(0.0, (wake - now) / 1000.0))
            self._wait(max(timeout, _MIN_WAIT))

    def _prune(self) -> None:
        """Delete one batch of old runs, if it is time for that (D191)."""
        retention_ms = self.app._retention_ms
        if retention_ms is None or time.monotonic() < self._prune_at:
            return
        more = False
        try:
            runs, more = self.engine.prune(retention_ms, False)
            if runs:
                self._emit(logging.INFO, "runs_pruned", "deleted %s old runs", runs, runs=runs)
        except DatabaseReplacedError:
            raise
        except StorageError as e:
            self._emit(
                logging.WARNING,
                "prune_failed",
                "deleting old runs failed (%s); trying again later",
                e,
                error=str(e),
            )
        self._prune_at = time.monotonic() + (0.0 if more else _PRUNE_INTERVAL)

    def _wait(self, timeout: float) -> None:
        timeout = min(timeout, max(self._prune_at - time.monotonic(), _MIN_WAIT))
        # Real time: with a ManualClock, engine time and real time differ,
        # but waiting is always in real time (API.md section 9).
        if self.stop is not None:
            end = time.monotonic() + timeout
            while not self.stop.is_set():
                remaining = end - time.monotonic()
                if remaining <= 0 or self._changed.wait(min(remaining, _STOP_POLL)):
                    return
        else:
            self._changed.wait(timeout)

    # -------------------------------------------------------------- dispatch

    def _dispatch(self, lease: Any) -> bool:
        """Start executing `lease`'s run. False if this worker must not run it."""
        definition = self.app._workflow_def(lease.name)
        if definition is None:
            # Another App sharing this file may define this workflow: give
            # the run back at once and never execute it here.
            if lease.name not in self._skip_names:
                self._skip_names.add(lease.name)
                self._emit(
                    logging.WARNING,
                    "workflow_unknown",
                    "workflow %r is not defined in this App; leaving its runs to other workers",
                    lease.name,
                    workflow=lease.name,
                )
            self._skip_ids.add(lease.workflow_id)
            self._give_back(lease)
            return False
        ctx = RunContext(
            self.engine, lease, is_async=definition.is_async, telemetry=self.app._telemetry
        )
        ctx.stop_event = self.stop
        ctx.fn = definition.fn
        emit(
            logging.DEBUG,
            "run_started",
            "run %s started (attempt %d)",
            lease.workflow_id,
            lease.attempt,
            **run_fields(lease),
        )
        if definition.is_async:
            loop = self._ensure_loop()
            future = asyncio.run_coroutine_threadsafe(self._run_async(ctx, definition), loop)
        else:
            pool = self._ensure_pool()
            future = pool.submit(contextvars.Context().run, self._run_sync, ctx, definition)
        with self._lock:
            self._running[ctx] = future
        future.add_done_callback(lambda _f, ctx=ctx: self._done(ctx))
        return True

    def _give_back(self, lease: Any) -> None:
        try:
            self.engine.release(lease)
        except (LeaseLostError, NotFoundError):
            pass  # it is somebody else's already
        except BelayError as e:
            emit(
                logging.WARNING,
                "release_failed",
                "could not release run %s (%s)",
                lease.workflow_id,
                type(e).__name__,
                **run_fields(lease),
                error_type=type(e).__name__,
            )

    def _done(self, ctx: RunContext) -> None:
        with self._lock:
            self._running.pop(ctx, None)
        self._changed.set()

    def _ensure_pool(self) -> concurrent.futures.ThreadPoolExecutor:
        if self._pool is None:
            self._pool = concurrent.futures.ThreadPoolExecutor(
                max_workers=self.concurrency, thread_name_prefix="belaydb-run"
            )
        return self._pool

    def _ensure_loop(self) -> asyncio.AbstractEventLoop:
        if self._loop is None:
            loop = asyncio.new_event_loop()
            loop.set_task_factory(branch_task_factory)
            loop.set_exception_handler(_report_exception)
            ready = threading.Event()

            def serve() -> None:
                asyncio.set_event_loop(loop)
                loop.call_soon(ready.set)
                while True:
                    # asyncio lets these two out of the loop when a task raises
                    # them. The task has its exception, so its run fails; the
                    # other runs must go on.
                    try:
                        return loop.run_forever()
                    except (SystemExit, KeyboardInterrupt):
                        pass

            thread = threading.Thread(target=serve, name="belaydb-async", daemon=True)
            thread.start()
            ready.wait()
            self._loop, self._loop_thread = loop, thread
        return self._loop

    # ------------------------------------------------------------ execution

    def _run_sync(self, ctx: RunContext, definition: WorkflowDef) -> None:
        with ctx.telemetry.run(ctx.lease) as ctx.recording:
            self._execute_sync(ctx, definition)

    def _execute_sync(self, ctx: RunContext, definition: WorkflowDef) -> None:
        _branch_var.set(ctx.main)
        exc: BaseException | None = None
        result: Any = None
        try:
            args, kwargs = _decode_input(ctx.lease)
            result = definition.fn(*args, **kwargs)
        except BaseException as e:
            exc = e
        try:
            self._finish(ctx, exc, result)
        except BaseException:
            self._internal_error(ctx)

    async def _run_async(self, ctx: RunContext, definition: WorkflowDef) -> None:
        with ctx.telemetry.run(ctx.lease) as ctx.recording:
            await self._execute_async(ctx, definition)

    async def _execute_async(self, ctx: RunContext, definition: WorkflowDef) -> None:
        _branch_var.set(ctx.main)
        ctx.tasks[asyncio.current_task()] = ctx.main
        exc: BaseException | None = None
        result: Any = None
        try:
            args, kwargs = _decode_input(ctx.lease)
            result = await definition.fn(*args, **kwargs)
        except BaseException as e:
            exc = e
        # Busy until the end is stored. A branch that nobody awaited may still
        # wait for something, and would otherwise suspend the finished run.
        ctx.main.busy += 1
        try:
            await asyncio.to_thread(self._finish, ctx, exc, result)
        except BaseException:
            self._internal_error(ctx)

    def _internal_error(self, ctx: RunContext) -> None:
        emit(
            logging.ERROR,
            "internal_error",
            "internal error finishing run %s",
            ctx.workflow_id,
            exc_info=True,
            **run_fields(ctx.lease),
        )

    def _finish(self, ctx: RunContext, exc: BaseException | None, result: Any) -> None:
        # Calls the engine, so async runs do this in a thread.
        outcome = _classify(ctx, exc, result)
        # Until the end is stored; a lost lease or an error of the engine keep it.
        ctx.recording.ended("abandoned")
        about = run_fields(ctx.lease)
        run = ctx.workflow_id
        if outcome.action == "suspended":
            # The engine already took the lease back.
            ctx.recording.ended("suspended")
            emit(logging.DEBUG, "run_suspended", "run %s suspended", run, **about)
            return
        if outcome.action == "abandon" or ctx.abandoned.is_set():
            if ctx.release_on_exit and not ctx.abandoned.is_set():
                try:
                    self.engine.release(ctx.lease)
                except BelayError:
                    pass  # lost anyway; it will expire
            return
        try:
            try:
                if outcome.action == "continue":
                    self.engine.continue_as_new(ctx.lease, outcome.data, JSON)
                else:
                    self.engine.complete(ctx.lease, outcome.kind, outcome.data, JSON)
            except PayloadTooLargeError as e:
                outcome = _failed(type(e).__name__, str(e))
                self.engine.complete(ctx.lease, outcome.kind, outcome.data, JSON)
        except (LeaseLostError, NotFoundError):
            message = "lease lost before completing run %s; abandoned"
            emit(logging.INFO, "lease_lost", message, run, **about)
        except StorageError as e:
            message = "storage error completing run %s (%s); abandoned"
            emit(logging.WARNING, "storage_error", message, run, e, **about, error=str(e))
        except BelayError as e:
            message = "engine error completing run %s (%s); abandoned"
            emit(logging.ERROR, "engine_error", message, run, e, **about, error=str(e))
        else:
            # Only now: before the commit it would be a claim, not a fact.
            if outcome.action == "continue":
                ctx.recording.ended("continued")
                message = "run %s goes on in round %d"
                begins = ctx.round + 1
                emit(logging.INFO, "run_continued", message, run, begins, **about, round=begins)
            elif outcome.kind == "ok":
                ctx.recording.ended("completed")
                emit(logging.INFO, "run_completed", "run %s completed", run, **about)
            else:
                kind = outcome.error_type
                ctx.recording.ended("failed", kind)
                message = "run %s failed (%s)"
                emit(logging.WARNING, "run_failed", message, run, kind, **about, error_type=kind)

    # -------------------------------------------------------------- renewal

    def _renew_loop(self) -> None:
        interval = self.app.lease_seconds / 3.0
        while not self._shutdown.wait(interval):
            with self._lock:
                contexts = list(self._running)
            for ctx in contexts:
                if ctx.dead or ctx.abandoned.is_set():
                    continue
                try:
                    ctx.lease = self.engine.renew(ctx.lease)
                except (LeaseLostError, NotFoundError):
                    if not ctx.dead:
                        emit(
                            logging.INFO,
                            "lease_lost",
                            "lease of run %s lost; abandoning it",
                            ctx.workflow_id,
                            **run_fields(ctx.lease),
                        )
                    ctx.abandoned.set()
                except StorageError as e:
                    # Maybe transient (busy); the next renewal may succeed
                    # before the lease runs out.
                    self._renewal_failed(logging.WARNING, "storage_error", ctx, e)
                except BelayError as e:
                    self._renewal_failed(logging.ERROR, "engine_error", ctx, e)

    def _renewal_failed(self, level: int, event: str, ctx: RunContext, e: BelayError) -> None:
        message = "lease renewal of run %s failed (%s)"
        about = run_fields(ctx.lease)
        emit(level, event, message, ctx.workflow_id, e, **about, error=str(e))

    # ------------------------------------------------------------- shutdown

    def _shutdown_error(self, message: str) -> None:
        self._emit(logging.DEBUG, "shutdown_error", message, exc_info=True)

    def _finish_all(self) -> None:
        with self._lock:
            running = dict(self._running)
        for ctx in running:
            ctx.stopping = True
        if running:
            concurrent.futures.wait(running.values())
        self._shutdown.set()
        if self._renewer is not None:
            self._renewer.join()
        if self._pool is not None:
            self._pool.shutdown(wait=True)
        if self._loop is not None and self._loop_thread is not None:
            try:
                asyncio.run_coroutine_threadsafe(_cancel_leftovers(), self._loop).result()
            except Exception:
                self._shutdown_error("error cancelling leftover tasks")
            try:
                asyncio.run_coroutine_threadsafe(
                    self._loop.shutdown_default_executor(), self._loop
                ).result()
            except Exception:
                self._shutdown_error("error shutting down the async executor")
            self._loop.call_soon_threadsafe(self._loop.stop)
            self._loop_thread.join()
            self._loop.close()
