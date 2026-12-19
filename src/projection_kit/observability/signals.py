"""Bounded metric names and operation spans. Exporters remain host-owned."""

import logging
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from enum import StrEnum
from time import perf_counter
from typing import Literal, get_args

from opentelemetry import metrics, trace
from opentelemetry.context import Context

from .logs import record

__all__ = ["Telemetry", "telemetry"]

_logger = logging.getLogger(__name__)


@contextmanager
def _trace_guard() -> Iterator[None]:
    """Isolate provider callbacks without catching application exceptions or cancellation."""
    try:
        yield
    except Exception:
        record(_logger, logging.WARNING, "telemetry.failed", "Trace recording failed")


class Operation(StrEnum):
    HTTP = "http"
    AUTHORIZE = "authorize"
    POLL = "poll"
    FETCH = "fetch"
    COMMIT = "commit"
    PUBLISH = "publish"
    REPLAY = "replay"
    REPLICA = "replica"


_Count = Literal[
    "observations",
    "changes",
    "duplicates",
    "coalesced",
    "stale",
    "db_writes",
    "replay",
    "frames",
    "bytes",
    "writer_acquisitions",
    "writer_losses",
    "retries",
    "errors",
    "requests",
    "overflows",
    "replica_commits",
    "routed",
    "audit_failures",
    "clock_skew",
    "repair_decisions",
    "repair_work",
]
Timing = Literal[
    "first_frame",
    "delivery",
    "poll_lag",
    "lifetime",
    "frame",
    "fingerprint",
    "commit_to_replica",
    "workspace_ready",
    "readiness_wait",
    "snapshot_admission",
    "snapshot_build",
    "snapshot_encode",
    "frame_decode",
    "snapshot_install",
    "snapshot_verify",
    "workspace_indexes",
]

# Durations use seconds. Preserve microsecond work and longer stream lifetimes.
_SECONDS = tuple(
    step * 10.0**power for power in range(-6, 5) for step in (1, 1.25, 1.5, 2, 3, 4, 5, 7.5)
)
_UTILIZATION = (0, 0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99, 1)
_DEPTH = (0, 1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 4096, 16384, 65536)


class Telemetry:
    """Bind instrument providers independently of the global application configuration.

    Args:
        meter_provider: Application metric provider or None for the global provider.
        tracer_provider: Application tracing provider or None for the global provider.
    """

    def __init__(
        self,
        *,
        meter_provider: metrics.MeterProvider | None = None,
        tracer_provider: trace.TracerProvider | None = None,
    ) -> None:
        meter = metrics.get_meter("projection_kit", meter_provider=meter_provider)
        self.tracer = trace.get_tracer("projection_kit", tracer_provider=tracer_provider)
        self._counts = {
            name: meter.create_counter("projection." + name, unit="By" if name == "bytes" else "1")
            for name in get_args(_Count)
        }
        self._timings = {
            name: meter.create_histogram(
                "projection." + name + ".duration",
                unit="s",
                explicit_bucket_boundaries_advisory=_SECONDS,
            )
            for name in (*get_args(Timing), *Operation)
        }
        self._active = meter.create_up_down_counter("projection.subscribers.active", unit="1")
        self._ring = meter.create_histogram(
            "projection.ring.utilization",
            unit="1",
            explicit_bucket_boundaries_advisory=_UTILIZATION,
        )
        self._backlog = meter.create_histogram(
            "projection.subscriber.backlog", unit="1", explicit_bucket_boundaries_advisory=_DEPTH
        )
        self._lag = meter.create_histogram(
            "projection.subscriber.sequence_lag",
            unit="1",
            explicit_bucket_boundaries_advisory=_DEPTH,
        )

    def _queued(self, depth: int, lag: int) -> None:
        """Sample a subscriber queue.

        Args:
            depth: Pending notifications.
            lag: Difference in committed sequence positions.
        """
        try:
            self._backlog.record(depth)
            self._lag.record(lag)
        except Exception:
            record(_logger, logging.WARNING, "telemetry.failed", "Queue sampling failed")

    @contextmanager
    def activate(self) -> Iterator[None]:
        """Use these providers in this context and its child tasks until exit.

        Yields:
            None. Create worker tasks inside the block so they inherit these providers. Exit
            restores the prior context.
        """
        token = _current.set(self)
        try:
            yield
        finally:
            _current.reset(token)

    def _count(self, name: _Count, value: int = 1, **labels: str) -> None:
        """Record a counter increment with bounded labels.

        Args:
            name: Instrument name.
            value: Increment in instrument units.
            **labels: String attributes with a bounded set of values, such as
                backend="sqlite". Omit record IDs, user IDs and credentials.
        """
        if value:
            try:
                self._counts[name].add(value, labels)
            except Exception:
                record(_logger, logging.WARNING, "telemetry.failed", "Metric recording failed")

    def _seconds(self, name: Timing | Operation, value: float, **labels: str) -> None:
        """Record elapsed time with bounded labels.

        Args:
            name: Operation or timing name.
            value: Duration in seconds.
            **labels: String attributes with a bounded set of values, such as
                backend="sqlite". Omit record IDs, user IDs and credentials.
        """
        try:
            self._timings[name].record(value, labels)
        except Exception:
            record(_logger, logging.WARNING, "telemetry.failed", "Duration recording failed")

    def _subscribers(self, delta: int) -> None:
        """Update the active subscription count.

        Args:
            delta: Signed change in active readers.
        """
        try:
            self._active.add(delta)
        except Exception:
            record(_logger, logging.WARNING, "telemetry.failed", "Subscription metric failed")

    def _utilization(self, ratio: float) -> None:
        """Sample replay capacity use.

        Args:
            ratio: Occupied fraction between zero and one.
        """
        try:
            self._ring.record(ratio)
        except Exception:
            record(_logger, logging.WARNING, "telemetry.failed", "Ring metric failed")

    @contextmanager
    def _operation(self, name: Operation, *, parent: Context | None = None) -> Iterator[trace.Span]:
        """Time an operation and close its span even on cancellation.

        Args:
            name: Bounded operation label.
            parent: Optional explicit OpenTelemetry parent context.

        Yields:
            The operation span for adding application attributes. The context owns its
            lifetime.
        """
        start = perf_counter()
        try:
            span = self.tracer.start_span(
                "projection." + name,
                context=parent,
                kind=trace.SpanKind.SERVER if name == Operation.HTTP else trace.SpanKind.INTERNAL,
            )
        except Exception:
            span = trace.INVALID_SPAN
        result = "ok"
        try:
            with trace.use_span(span, record_exception=False, set_status_on_exception=False):
                yield span
        except BaseException as exc:
            result = "error" if isinstance(exc, Exception) else "cancelled"
            if result == "error" and name != Operation.HTTP:
                self._count("errors", operation=name)
                with _trace_guard():
                    span.set_status(trace.StatusCode.ERROR)
            raise
        finally:
            if name != Operation.HTTP:
                self._seconds(name, perf_counter() - start, outcome=result)
            with _trace_guard():
                span.end()


@contextmanager
def duration(name: Timing) -> Iterator[None]:
    """Measure a stage without creating a span or counting nested errors twice."""
    started = perf_counter()
    outcome = "ok"
    try:
        yield
    except BaseException as exc:
        if isinstance(exc, TimeoutError):
            outcome = "timeout"
        else:
            outcome = "error" if isinstance(exc, Exception) else "cancelled"
        raise
    finally:
        telemetry()._seconds(name, perf_counter() - started, outcome=outcome)


_default = Telemetry()
_current = ContextVar("projection_telemetry", default=_default)


def telemetry() -> Telemetry:
    """Resolve instrumentation for the current task.

    Returns:
        The providers and instruments selected by the active context, or the default
        instance outside an activation.
    """
    return _current.get()
