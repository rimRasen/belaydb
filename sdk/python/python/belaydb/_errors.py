"""Public exception classes (API.md section 8).

The engine's errors are the native classes themselves, re-exported, so
``except belaydb.BelayError`` catches errors raised by the Rust engine too.
The Python-only errors subclass the native ``BelayError``.
"""

from __future__ import annotations

from belaydb._native import (
    AlreadyFinishedError,
    BelayError,
    DatabaseReplacedError,
    DivergenceError,
    LeaseLostError,
    NotFailedError,
    NotFoundError,
    PayloadTooLargeError,
    SqlError,
    StepAlreadyRecordedError,
    StorageError,
)

__all__ = [
    "AlreadyFinishedError",
    "BelayError",
    "DatabaseReplacedError",
    "DivergenceError",
    "DurabilityWarning",
    "InputMismatchWarning",
    "LeaseLostError",
    "NotFailedError",
    "NotFoundError",
    "NotInStepError",
    "NotInWorkflowError",
    "PayloadTooLargeError",
    "SqlError",
    "StepAlreadyRecordedError",
    "StepError",
    "StorageError",
    "WorkflowCancelledError",
    "WorkflowConflictError",
    "WorkflowFailedError",
]


class DurabilityWarning(UserWarning):
    """An engine setting weakens a durability guarantee (API.md section 2)."""


class InputMismatchWarning(UserWarning):
    """``start`` with an existing id but different input; the input was ignored."""


class WorkflowConflictError(BelayError):
    """``start`` with an id that already belongs to another workflow."""

    def __init__(self, workflow_id: str, existing_name: str, requested_name: str) -> None:
        super().__init__(
            f"workflow id {workflow_id!r} already belongs to workflow "
            f"{existing_name!r}, not {requested_name!r}"
        )
        self.workflow_id = workflow_id
        self.existing_name = existing_name
        self.requested_name = requested_name


class WorkflowFailedError(BelayError):
    """``handle.result()`` of a run that completed as failed."""

    def __init__(self, error_type: str, message: str, workflow_id: str | None = None) -> None:
        super().__init__(f"{error_type}: {message}" if message else error_type)
        self.error_type = error_type
        self.message = message
        self.workflow_id = workflow_id


class WorkflowCancelledError(BelayError):
    """``handle.result()`` of a cancelled run."""

    def __init__(self, workflow_id: str) -> None:
        super().__init__(f"workflow {workflow_id!r} was cancelled")
        self.workflow_id = workflow_id


class StepError(BelayError):
    """A step failed for good (retries exhausted); raised into the workflow."""

    def __init__(
        self, step_name: str, error_type: str, message: str, attempts: int | None
    ) -> None:
        tries = "" if attempts is None else f" after {attempts} attempt(s)"
        detail = f"{error_type}: {message}" if message else error_type
        super().__init__(f"step {step_name!r} failed{tries}: {detail}")
        self.step_name = step_name
        self.error_type = error_type
        self.message = message
        self.attempts = attempts


class WaitTimeoutError(BelayError, TimeoutError):
    """``belaydb.recv`` or a child's ``result`` got nothing within its timeout."""


class NotInWorkflowError(BelayError):
    """``belaydb.sleep`` called outside a running workflow (or inside a step)."""


class NotInStepError(BelayError):
    """``belaydb.idempotency_key()`` called outside a running step."""
