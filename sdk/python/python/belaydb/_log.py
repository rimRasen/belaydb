"""Structured log records (API.md section 6).

Every record the SDK logs says in words what happened, and carries the same
facts as data in ``record.belaydb``: a dict with an ``event`` name and fields
such as ``workflow_id``. They are in one attribute, not many, because names
like ``name`` are taken by ``logging`` itself.

Payloads never go in, neither in the words nor in the fields: inputs, results
and the messages of errors that user code raised. Class names of errors may.
"""

from __future__ import annotations

import datetime
import json
import logging
from typing import Any

log = logging.getLogger("belaydb")


def emit(
    level: int, event: str, message: str, *args: Any, exc_info: bool = False, **fields: Any
) -> None:
    log.log(
        level,
        message,
        *args,
        exc_info=exc_info,
        extra={"belaydb": {"event": event, **fields}},
        stacklevel=2,  # the caller's file and line, not this one
    )


def run_fields(lease: Any) -> dict[str, Any]:
    """The fields that every event about one execution of a run has."""
    return {
        "workflow_id": lease.workflow_id,
        "workflow": lease.name,
        "attempt": lease.attempt,
        "worker_id": lease.owner,
    }


class JsonLogFormatter(logging.Formatter):
    """Formats each record as one line of JSON.

    Keys: ``time`` (UTC), ``level``, ``logger``, ``message``, then the fields
    of the event, and ``exception`` with the traceback if there is one. Works
    for records of any logger; those of others just have no event fields.
    """

    def format(self, record: logging.LogRecord) -> str:
        time = datetime.datetime.fromtimestamp(record.created, datetime.timezone.utc)
        entry: dict[str, Any] = {
            "time": time.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        fields = getattr(record, "belaydb", None)
        if isinstance(fields, dict):
            entry.update(fields)
        if record.exc_info:
            entry["exception"] = self.formatException(record.exc_info)
        # default=str: a formatter must not fail on another logger's record.
        return json.dumps(entry, default=str)
