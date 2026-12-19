"""JSON output for package events. No exception text, SQL, stack locals or source lines."""

import json
import logging
from datetime import UTC, datetime
from functools import cache
from threading import Lock
from time import monotonic
from typing import LiteralString

from opentelemetry import trace

from ..contracts.errors import ProjectionError
from .context import current_request

__all__ = ["ContextFilter", "JsonFormatter", "configure_logging"]


class ContextFilter(logging.Filter):
    """Enrich a host handler with request and trace context before queueing.

    Args:
        name: Optional logger name passed to the standard filter constructor.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        """Attach the available context without exposing actor or tenant identifiers.

        Args:
            record: Record being prepared on the request thread.

        Returns:
            True, including when the tracing provider is unavailable.
        """
        ctx = current_request()
        if ctx:
            record.projection_context = ctx.model_dump(
                mode="json", exclude={"actor_id", "tenant_id"}
            )
        try:
            span = trace.get_current_span().get_span_context()
        except Exception:
            return True
        if span.is_valid:
            record.trace_id = trace.format_trace_id(span.trace_id)
            record.span_id = trace.format_span_id(span.span_id)
        return True


class JsonFormatter(logging.Formatter):
    """Format only known structured fields. No arbitrary extra fields or traceback text.

    Args:
        fmt: Standard logging format argument. Output uses the fixed JSON fields.
        datefmt: Standard logging date format argument.
        style: Standard logging format style.
        validate: Check standard formatter arguments.
        defaults: Optional logging formatter defaults.

    Raises:
        ValueError: The logging style is unknown or validation rejects the format.
    """

    def format(self, record: logging.LogRecord) -> str:
        """Encode allowlisted fields as JSON.

        Args:
            record: Package log event.

        Returns:
            One JSON log entry. The logging handler supplies the line terminator.
        """
        data = {
            "timestamp": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for field in (
            "event",
            "trace_id",
            "span_id",
            "error_code",
            "retryable",
            "cause_type",
            "error_origin",
            "projection_context",
            "audit",
            "error_type",
            "retry_seconds",
            "suppressed",
            "pages",
            "watermark_ms",
            "change_count",
            "head",
            "after_seq",
            "epoch",
        ):
            if field in record.__dict__:
                data[field] = record.__dict__[field]
        return json.dumps(data, separators=(",", ":"))


@cache
def _stderr() -> logging.Handler:
    handler = logging.StreamHandler()
    handler.addFilter(ContextFilter())
    handler.setFormatter(JsonFormatter())
    return handler


def configure_logging(handler: logging.Handler | None = None, level: int = logging.INFO) -> None:
    """Opt into dedicated package logging. Otherwise records propagate to the host.

    Args:
        handler: Host-owned destination, used unchanged. Omit for JSON on stderr.
            The caller retains responsibility for closing the supplied handler.
        level: Minimum severity on the projection_kit logger.

    Attaches the same handler only once and stops propagation to the root logger.
    Skip this helper when using your application's logging configuration.
    """
    if handler is None:
        handler = _stderr()
    logger = logging.getLogger("projection_kit")
    logger.addHandler(handler)
    logger.setLevel(level)
    logger.propagate = False


# Bound memory independently of application errors and never retain exception objects.
_recent: dict[tuple[str, ...], tuple[float, int]] = {}
_lock = Lock()


def _repetitions(key: tuple[str, ...]) -> int | None:
    """Return the suppressed count for the next report, or None to skip this one."""
    with _lock:
        now = monotonic()
        if key in _recent:
            last, count = _recent[key]
            if now - last < 60:
                _recent[key] = (last, count + 1)
                return None
            del _recent[key]
        else:
            count = 0
            if len(_recent) >= 128:
                del _recent[next(iter(_recent))]
        _recent[key] = (now, 0)
        return count


def record(
    logger: logging.Logger,
    level: int,
    event: LiteralString,
    message: LiteralString,
    **fields: str | int | bool,
) -> None:
    """A failing host handler must never change the outcome of a committed write."""
    try:
        if not logger.isEnabledFor(level):
            return
        if level >= logging.WARNING and event != "poll.failed":
            suppressed = _repetitions(
                (
                    logger.name,
                    logging.getLevelName(level),
                    event,
                    message,
                    str(fields.get("error_code", "")),
                    str(fields.get("error_type", "")),
                    str(fields.get("error_origin", "")),
                )
            )
            if suppressed is None:
                return
            if suppressed:
                fields["suppressed"] = suppressed
        logger.log(level, message, extra={"event": event, **fields})
    except Exception:
        # Logging a second time here would recurse into the failed handler.
        return


def failure(
    logger: logging.Logger,
    event: LiteralString,
    exc: Exception,
    *,
    will_retry: bool,
    retry_seconds: int | None = None,
) -> None:
    level = logging.WARNING if will_retry else logging.ERROR
    if not logger.isEnabledFor(level):
        return
    fields: dict[str, str | int | bool] = {
        "error_type": type(exc).__name__,
        "retryable": will_retry,
    }
    if isinstance(exc, ProjectionError):
        fields["error_code"] = exc.code
    elif isinstance(exc, TimeoutError):
        fields["error_code"] = "timeout"
    elif isinstance(exc, ConnectionError):
        fields["error_code"] = "connection_error"
    else:
        fields["error_code"] = "unexpected"
    if exc.__cause__ is not None:
        fields["cause_type"] = type(exc.__cause__).__name__
    if retry_seconds is not None:
        fields["retry_seconds"] = retry_seconds
    tb = exc.__traceback__
    if tb:
        while tb.tb_next is not None:
            tb = tb.tb_next
        fields["error_origin"] = f"{tb.tb_frame.f_code.co_qualname}:{tb.tb_lineno}"
    record(logger, level, event, event, **fields)
