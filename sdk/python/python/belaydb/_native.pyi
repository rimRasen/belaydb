"""Type stubs for the Rust extension module ``belaydb._native``.

Not public API: the ``belaydb`` package builds the SDK on top of it
(sdk/python/API.md). Every engine call releases the GIL.
"""

import os
from typing import Any, Literal

SLEEP_ENCODING: str
"""Encoding tag of a durable sleep's checkpoint; its bytes are the deadline (ms) as text."""

RECOVERY_LIMIT_ENCODING: str
"""Encoding tag of the error the engine records when it gives up on a run that
keeps losing its worker; its bytes are the number of recoveries as text."""

# Outcomes of messages, waits and children (API.md sections 12, 13).
SEND_ENCODING: str
UNDELIVERABLE_ENCODING: str
TIMEOUT_ENCODING: str
CHILD_ENCODING: str
CHILD_CONFLICT_ENCODING: str
CANCELLED_ENCODING: str
NOT_FOUND_ENCODING: str

class BelayError(Exception): ...

class StorageError(BelayError):
    retryable: bool

class DatabaseReplacedError(StorageError): ...
class SqlError(BelayError):
    sqlite_errorcode: int | None

class NotFoundError(BelayError): ...
class AlreadyFinishedError(BelayError): ...
class LeaseLostError(BelayError): ...
class DivergenceError(BelayError): ...
class StepAlreadyRecordedError(BelayError): ...
class NotFailedError(BelayError): ...
class PayloadTooLargeError(BelayError): ...

def version() -> str:
    """Version of the native extension (the ``belaydb-py`` crate)."""
    ...

def sqlite_version() -> str:
    """Version of the SQLite library bundled into the engine."""
    ...

def cli_main(args: list[str]) -> int:
    """Run the operator command line; ``args[0]`` is the program name.
    Returns the exit code."""
    ...

def random_worker_id() -> str:
    """A random worker id (128 bits, hex)."""
    ...

def step_idempotency_key(
    workflow_id: str, index: int, branch: str = "", round: int = 1
) -> str:
    """Stable idempotency key for step ``index`` of run ``workflow_id`` (G4)."""
    ...

class ManualClock:
    """A clock that only moves when told to. For tests."""

    def __init__(self, start_ms: int = 1_767_225_600_000) -> None: ...
    def advance(self, seconds: float) -> None: ...
    def set(self, ms: int) -> None: ...
    def now_ms(self) -> int: ...

class Lease:
    """Permission to execute one run. Immutable."""

    @property
    def workflow_id(self) -> str: ...
    @property
    def name(self) -> str: ...
    @property
    def input(self) -> bytes | None: ...
    @property
    def input_encoding(self) -> str | None: ...
    @property
    def owner(self) -> str: ...
    @property
    def attempt(self) -> int: ...
    @property
    def round(self) -> int: ...
    @property
    def expires_at_ms(self) -> int: ...

OutcomeTuple = tuple[Literal["ok", "err"], bytes, str]

# (columns, rows, rowcount, lastrowid)
SqlRows = tuple[list[str], list[tuple[Any, ...]], int, int | None]

class Transaction:
    """An open write transaction."""

    def execute(self, sql: str, params: Any) -> SqlRows: ...
    def commit(self, data: bytes, encoding: str) -> None:
        """Commit; a step's transaction takes the step's result, others ignore it."""
        ...
    def rollback(self) -> None:
        """Undo everything. Does nothing if the transaction is over."""
        ...

class Engine:
    def __init__(
        self,
        path: str | os.PathLike[str],
        *,
        lease_ms: int = 30_000,
        synchronous: Literal["full", "normal"] = "full",
        clock: ManualClock | None = None,
        seed: int | None = None,
        max_recoveries: int | None = None,
        max_payload_bytes: int | None = None,
        max_transaction_ms: int | None = None,
    ) -> None: ...
    @property
    def warnings(self) -> list[str]: ...
    def now_ms(self) -> int: ...
    def start_workflow(
        self,
        workflow_id: str,
        name: str,
        input: bytes | None = None,
        encoding: str | None = None,
        queue: str | None = None,
    ) -> tuple[bool, str, str, bool]:
        """(started, name, status, same_input); started=False when the id already existed."""
        ...
    def claim(self, worker_id: str, limit: int) -> list[Lease]: ...
    def claim_reporting(
        self, worker_id: str, limit: int
    ) -> tuple[list[Lease], list[tuple[str, str]]]:
        """(leases, [(workflow_id, name)] of the runs this call gave up on)."""
        ...
    def renew(self, lease: Lease) -> Lease: ...
    def release(self, lease: Lease) -> None: ...
    def lookup_step(
        self,
        run: Lease | str,
        index: int,
        name: str,
        branch: str = "",
        fingerprint: bytes | None = None,
    ) -> tuple[Literal["ok", "err"], bytes, str, int] | None:
        """(kind, data, encoding, attempts). Other name or fingerprint than
        recorded: DivergenceError. With a lease only in its round, else
        LeaseLostError; with an ID in whichever round the run is."""
        ...
    def record_step(
        self,
        lease: Lease,
        index: int,
        name: str,
        kind: Literal["ok", "err"],
        data: bytes,
        encoding: str,
        branch: str = "",
        fingerprint: bytes | None = None,
    ) -> None: ...
    def sleep(
        self, lease: Lease, index: int, name: str, duration_ms: int, branch: str = ""
    ) -> int | None:
        """None if over; else the deadline (ms) and the lease was given back."""
        ...
    def fail_step(
        self,
        lease: Lease,
        index: int,
        name: str,
        error: bytes,
        encoding: str,
        max_attempts: int,
        initial_backoff_ms: int,
        max_backoff_ms: int,
        branch: str = "",
        fingerprint: bytes | None = None,
    ) -> tuple[Literal["retry", "gave_up"], int, int | None]:
        """('retry', failures, wake_at_ms) or ('gave_up', attempts, None)."""
        ...
    def postpone_step(
        self,
        lease: Lease,
        index: int,
        name: str,
        delay_ms: int,
        timeout_ms: int | None,
        error: bytes,
        encoding: str,
        branch: str = "",
        fingerprint: bytes | None = None,
    ) -> tuple[bool, int]:
        """(True, until_ms), and the lease is kept; or (False, attempts): the time
        is over and ``error`` is the step's outcome."""
        ...
    def postponed_until(self, lease: Lease, index: int, branch: str = "") -> int | None:
        """Until when (ms) a step that said "not yet" must not run; None: it may."""
        ...
    def complete(
        self, lease: Lease, kind: Literal["ok", "err"], data: bytes, encoding: str
    ) -> None: ...
    def continue_as_new(self, lease: Lease, data: bytes, encoding: str) -> None: ...
    def recorded_from(
        self, run: Lease | str, index: int, branch: str = ""
    ) -> tuple[str, int, str] | None:
        """(branch, index, name) of the first recorded step at or after ``index``."""
        ...
    def retry_failed(self, workflow_id: str) -> None: ...
    def cancel(self, workflow_id: str) -> None: ...
    def close(self) -> None: ...
    def prune(self, older_than_ms: int, failed: bool) -> tuple[int, bool]: ...
    def get(self, workflow_id: str) -> dict | None: ...
    def list(self, status: str | None = None, limit: int = 100) -> list[dict]: ...
    def history(self, workflow_id: str) -> list[tuple[int, str, str, bytes, str, str]]: ...
    def next_wake_at(self) -> int | None: ...
    def send(
        self, to: str, topic: str, data: bytes, encoding: str, key: str | None = None
    ) -> bool:
        """False if the key was known already."""
        ...
    def send_step(
        self,
        lease: Lease,
        index: int,
        name: str,
        to: str,
        topic: str,
        data: bytes,
        encoding: str,
        key: str | None = None,
        branch: str = "",
        fingerprint: bytes | None = None,
    ) -> tuple[Literal["ok", "err"], bytes, str]: ...
    def begin_step(
        self,
        lease: Lease,
        index: int,
        name: str,
        branch: str = "",
        fingerprint: bytes | None = None,
    ) -> Transaction: ...
    def begin_transaction(self) -> Transaction: ...
    def query(self, sql: str, params: Any) -> SqlRows: ...
    def patched(
        self, lease: Lease, branch: str, index: int, next_child: int, name: str
    ) -> bool: ...
    def begin_sleep(
        self,
        lease: Lease,
        index: int,
        name: str,
        duration_ms: int,
        branch: str = "",
    ) -> tuple[Literal["ok", "err"], bytes, str] | None:
        """None until the sleep is over. Keeps the lease."""
        ...
    def recv(
        self,
        lease: Lease,
        index: int,
        name: str,
        topic: str,
        timeout_ms: int | None = None,
        branch: str = "",
    ) -> tuple[Literal["ok", "err"], bytes, str] | None:
        """None while there is no message."""
        ...
    def start_child(
        self,
        lease: Lease,
        index: int,
        name: str,
        child_id: str | None,
        workflow: str,
        data: bytes,
        encoding: str,
        queue: str | None = None,
        branch: str = "",
        fingerprint: bytes | None = None,
    ) -> tuple[Literal["ok", "err"], bytes, str]: ...
    def wait_run(
        self,
        lease: Lease,
        index: int,
        name: str,
        target: str,
        timeout_ms: int | None = None,
        branch: str = "",
    ) -> tuple[Literal["ok", "err"], bytes, str] | None:
        """None while the run is unfinished."""
        ...
    def park(self, lease: Lease, steps: list[tuple[str, int]]) -> bool:
        """Suspend a run that waits at these (branch, index); False if one is over."""
        ...
    def set_queue(
        self,
        name: str,
        max_running: int | None = None,
        rate: tuple[int, int] | None = None,
    ) -> None:
        """``rate`` is (limit, period in ms)."""
        ...
    def set_schedule(
        self,
        name: str,
        cron: str,
        workflow: str,
        input: bytes,
        encoding: str,
        timezone: str,
        queue: str | None,
        max_delay_ms: int | None,
    ) -> None: ...
    def remove_schedule(self, name: str) -> bool: ...
    def schedules(self) -> list[dict[str, Any]]: ...
