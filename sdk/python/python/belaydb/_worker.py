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
import threading
import time
from typing import TYPE_CHECKING, Any

from belaydb import _native
from belaydb._errors import (
    BelayError,
    LeaseLostError,
    NotFoundError,
    PayloadTooLargeError,
    StorageError,
)
from belaydb._runtime import (
    JSON,
    RunContext,
    _Abandoned,
    _branch_var,
    _Diverged,
    _RunInterrupt,
    _Suspended,
    branch_task_factory,
    encode_json,
    failure_payload,
)

if TYPE_CHECKING:
    from belaydb._app import App, WorkflowDef

log = logging.getLogger("belaydb")

# Shortest idle wait, so a due-but-unclaimable run cannot make the loop spin.
_MIN_WAIT = 0.005
# Longest uninterrupted wait while a `stop` event is being watched.
_STOP_POLL = 0.05


class _Outcome:
    """What to do with a run once its code has stopped executing."""

    __slots__ = ("action", "data", "kind")

    def __init__(self, action: str, kind: str = "", data: bytes = b"") -> None:
        self.action = action  # "complete" | "suspended" | "abandon"
        self.kind = kind
        self.data = data


def _failed(error_type: str, message: str) -> _Outcome:
    return _Outcome("complete", "err", encode_json({"type": error_type, "message": message}))


def _interrupt_of(exc: BaseException) -> BaseException | None:
    """The internal interrupt carried by `exc`, also inside exception groups
    (asyncio.TaskGroup wraps child failures). Divergence wins over abandon,
    abandon over suspension."""
    if isinstance(exc, _RunInterrupt):
        return exc
    if isinstance(exc, BaseExceptionGroup):
        for kind in (_Diverged, _Abandoned, _Suspended):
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
        log.warning("run %s diverged from its history; failing it", ctx.workflow_id)
        return _failed("DivergenceError", interrupt.message)
    if exc is None:
        try:
            ctx.check_nothing_dropped()
        except _RunInterrupt as e:
            return _classify(ctx, e, None)
        try:
            return _Outcome("complete", "ok", encode_json(result))
        except (TypeError, ValueError) as e:
            return _failed(type(e).__name__, str(e))
    if isinstance(exc, Exception):
        payload = failure_payload(exc)
        return _Outcome("complete", "err", encode_json(payload))
    # KeyboardInterrupt, SystemExit, CancelledError...: not a workflow
    # failure. Give the run back so another worker can take it.
    log.warning(
        "run %s interrupted by %s; releasing it", ctx.workflow_id, type(exc).__name__
    )
    ctx.release_on_exit = True
    return _Outcome("abandon")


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

    # ------------------------------------------------------------------ main

    def run(self) -> None:
        log.debug("worker %s starting", self.worker_id)
        self._renewer = threading.Thread(
            target=self._renew_loop, name=f"belaydb-renew-{self.worker_id[:8]}", daemon=True
        )
        self._renewer.start()
        try:
            self._main_loop()
        finally:
            self._finish_all()
            log.debug("worker %s stopped", self.worker_id)

    def _stopped(self) -> bool:
        return self.stop is not None and self.stop.is_set()

    def _main_loop(self) -> None:
        while not self._stopped():
            self._changed.clear()
            with self._lock:
                free = self.concurrency - len(self._running)
                executing = len(self._running)
            claimed = 0
            newly_skipped = False
            if free > 0:
                try:
                    # Ask for extra leases to cover runs this worker skips
                    # (oldest-first claiming would otherwise starve ours).
                    leases = self.engine.claim(self.worker_id, free + len(self._skip_ids))
                except StorageError as e:
                    log.warning("claim failed (%s); retrying after poll_interval", e)
                    self._wait(self.poll_interval)
                    continue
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
            except StorageError as e:
                log.warning("reading deadlines failed (%s); retrying after poll_interval", e)
                self._wait(self.poll_interval)
                continue
            if self.until_idle and executing == 0:
                if wake is None or wake > now:
                    return
                # A deadline is due but nothing was claimable yet: look again soon.
                self._wait(_MIN_WAIT)
                continue
            timeout = self.poll_interval
            if wake is not None:
                timeout = min(timeout, max(0.0, (wake - now) / 1000.0))
            self._wait(max(timeout, _MIN_WAIT))

    def _wait(self, timeout: float) -> None:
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
                log.warning(
                    "workflow %r is not defined in this App; leaving its runs to other workers",
                    lease.name,
                )
            self._skip_ids.add(lease.workflow_id)
            self._give_back(lease)
            return False
        ctx = RunContext(self.engine, lease, is_async=definition.is_async)
        ctx.stop_event = self.stop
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
        except BelayError as e:
            log.warning("could not release run %s (%s)", lease.workflow_id, type(e).__name__)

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
            ready = threading.Event()

            def serve() -> None:
                asyncio.set_event_loop(loop)
                loop.call_soon(ready.set)
                loop.run_forever()

            thread = threading.Thread(target=serve, name="belaydb-async", daemon=True)
            thread.start()
            ready.wait()
            self._loop, self._loop_thread = loop, thread
        return self._loop

    # ------------------------------------------------------------ execution

    def _run_sync(self, ctx: RunContext, definition: WorkflowDef) -> None:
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
            log.exception("internal error finishing run %s", ctx.workflow_id)

    async def _run_async(self, ctx: RunContext, definition: WorkflowDef) -> None:
        _branch_var.set(ctx.main)
        exc: BaseException | None = None
        result: Any = None
        try:
            args, kwargs = _decode_input(ctx.lease)
            result = await definition.fn(*args, **kwargs)
        except BaseException as e:
            exc = e
        try:
            await asyncio.to_thread(self._finish, ctx, exc, result)
        except BaseException:
            log.exception("internal error finishing run %s", ctx.workflow_id)

    def _finish(self, ctx: RunContext, exc: BaseException | None, result: Any) -> None:
        # Calls the engine, so async runs do this in a thread.
        outcome = _classify(ctx, exc, result)
        if outcome.action == "suspended":
            return  # the engine already took the lease back
        if outcome.action == "abandon" or ctx.abandoned.is_set():
            if ctx.release_on_exit and not ctx.abandoned.is_set():
                try:
                    self.engine.release(ctx.lease)
                except BelayError:
                    pass  # lost anyway; it will expire
            return
        try:
            try:
                self.engine.complete(ctx.lease, outcome.kind, outcome.data, JSON)
            except PayloadTooLargeError as e:
                failed = _failed(type(e).__name__, str(e))
                self.engine.complete(ctx.lease, failed.kind, failed.data, JSON)
        except (LeaseLostError, NotFoundError):
            log.info("lease lost before completing run %s; abandoned", ctx.workflow_id)
        except StorageError as e:
            log.warning("storage error completing run %s (%s); abandoned", ctx.workflow_id, e)
        except BelayError as e:
            log.error("engine error completing run %s (%s); abandoned", ctx.workflow_id, e)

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
                        log.info("lease of run %s lost; abandoning it", ctx.workflow_id)
                    ctx.abandoned.set()
                except StorageError as e:
                    # Maybe transient (busy); the next renewal may succeed
                    # before the lease runs out.
                    log.warning("lease renewal of run %s failed (%s)", ctx.workflow_id, e)
                except BelayError as e:
                    log.error("lease renewal of run %s failed (%s)", ctx.workflow_id, e)

    # ------------------------------------------------------------- shutdown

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
                log.debug("error cancelling leftover tasks", exc_info=True)
            try:
                asyncio.run_coroutine_threadsafe(
                    self._loop.shutdown_default_executor(), self._loop
                ).result()
            except Exception:
                log.debug("error shutting down the async executor", exc_info=True)
            self._loop.call_soon_threadsafe(self._loop.stop)
            self._loop_thread.join()
            self._loop.close()
