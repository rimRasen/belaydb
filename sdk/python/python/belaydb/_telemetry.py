"""Spans and metrics for the user's own OpenTelemetry (API.md section 17).

Only the OpenTelemetry *API* is used, and only by an App with
``telemetry=True``. Where the data goes, if anywhere, is up to the OpenTelemetry
SDK that the application sets up. belaydb sends nothing (DECISIONS D194).

As in the logs, payloads never go in, nor do the messages of errors that user
code raised. That is why ``record_exception`` isn't used.
"""

from __future__ import annotations

import logging
import time
from typing import Any

from belaydb import _native
from belaydb._log import emit


class Recording:
    """One execution of a run or a step. This one records nothing."""

    def __enter__(self) -> Recording:
        return self

    def __exit__(self, *exc: object) -> None:
        pass

    def ended(self, outcome: str, error_type: str | None = None) -> None:
        """How it ended. The last call counts."""


class Telemetry:
    """The default: nothing is recorded."""

    _nothing = Recording()

    def run(self, lease: Any) -> Recording:
        return self._nothing

    def step(self, lease: Any, pos: object, name: str) -> Recording:
        return self._nothing


class OpenTelemetry(Telemetry):
    def __init__(self) -> None:
        try:
            from opentelemetry import context, metrics, trace
        except ImportError as e:
            raise ImportError(
                "telemetry=True needs OpenTelemetry: pip install 'belaydb[otel]'"
            ) from e
        self.context = context
        self.trace = trace
        version = _native.version()
        self.tracer = trace.get_tracer("belaydb", version)
        meter = metrics.get_meter("belaydb", version)
        self.run_duration = meter.create_histogram(
            "belaydb.run.duration", unit="s", description="Executions of workflow runs"
        )
        self.step_duration = meter.create_histogram(
            "belaydb.step.duration", unit="s", description="Executions of steps"
        )
        self._failed = False

    def run(self, lease: Any) -> Recording:
        # A trace of its own, also if run_worker was called inside a span.
        return _Recording(
            self,
            f"run {lease.name}",
            self.run_duration,
            {"belaydb.workflow": lease.name},
            {
                "belaydb.workflow_id": lease.workflow_id,
                "belaydb.attempt": lease.attempt,
                "belaydb.worker_id": lease.owner,
            },
            parent=self.context.Context(),
        )

    def step(self, lease: Any, pos: object, name: str) -> Recording:
        return _Recording(
            self,
            f"step {name}",
            self.step_duration,
            {"belaydb.workflow": lease.name, "belaydb.step": name},
            {"belaydb.workflow_id": lease.workflow_id, "belaydb.step_position": str(pos)},
        )

    def failed(self, e: Exception) -> None:
        """Whatever goes wrong here is no reason to fail a run."""
        if not self._failed:
            self._failed = True
            kind = type(e).__name__
            message = "recording telemetry failed (%s); further failures are not logged"
            emit(logging.WARNING, "telemetry_failed", message, kind, error_type=kind)


class _Recording(Recording):
    def __init__(
        self,
        telemetry: OpenTelemetry,
        name: str,
        duration: Any,
        labels: dict[str, Any],
        details: dict[str, Any],
        parent: Any = None,
    ) -> None:
        self.telemetry = telemetry
        self.name = name
        self.duration = duration
        # On the span and the metric. IDs are on the span only: as a label,
        # each run would make a new time series.
        self.labels = labels
        self.details = details
        self.parent = parent
        self.span: Any = None
        self.token: Any = None
        self.outcome: str | None = None
        self.error_type: str | None = None

    def __enter__(self) -> Recording:
        t = self.telemetry
        try:
            self.span = t.tracer.start_span(
                self.name, context=self.parent, attributes={**self.labels, **self.details}
            )
            self.token = t.context.attach(t.trace.set_span_in_context(self.span, self.parent))
        except Exception as e:
            t.failed(e)
        self.started = time.perf_counter()
        return self

    def ended(self, outcome: str, error_type: str | None = None) -> None:
        self.outcome, self.error_type = outcome, error_type

    def __exit__(self, kind: type[BaseException] | None, *exc: object) -> None:
        seconds = time.perf_counter() - self.started
        t = self.telemetry
        if self.outcome is None and kind is not None and issubclass(kind, Exception):
            self.ended("error", kind.__name__)
        # Any other exception stops the run itself.
        outcome = self.outcome or ("ok" if kind is None else "interrupted")
        labels = {**self.labels, "belaydb.outcome": outcome}
        if self.error_type is not None:
            labels["error.type"] = self.error_type
        try:
            if self.token is not None:
                t.context.detach(self.token)
            if self.span is not None:
                self.span.set_attributes(labels)
                if self.error_type is not None:
                    self.span.set_status(t.trace.Status(t.trace.StatusCode.ERROR))
                self.span.end()
            self.duration.record(seconds, labels)
        except Exception as e:
            t.failed(e)
