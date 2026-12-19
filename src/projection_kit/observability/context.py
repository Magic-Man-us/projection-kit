"""Application-owned structured logging and explicitly allowlisted audit arguments."""

import logging
import math
import re
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field

from ..contracts.models import Contract

__all__ = ["AuditEvent", "AuditSink", "RequestContext", "current_request"]

type Scalar = str | bool | int | float | None
type Outcome = Literal[
    "complete",
    "denied",
    "invalid",
    "disconnected",
    "cancelled",
    "access_changed",
    "unavailable",
    "internal_error",
    "invalid_cursor",
]
_sensitive = re.compile(
    r"password|passwd|secret|token|auth|credential|signature|cookie|key|cursor|resume|bearer|session|passphrase|private|header",
    re.I,
)


def arguments(query: BaseModel) -> dict[str, Scalar]:
    """Inspect validated top-level scalar values only. Never call application serializers."""
    result: dict[str, Scalar] = {}
    for name, field in type(query).model_fields.items():
        policy = field.json_schema_extra
        if not isinstance(policy, dict) or policy.get("audit") is not True or field.exclude:
            continue
        names = (name, field.alias, field.validation_alias, field.serialization_alias)
        if any(
            alias is not None and (not isinstance(alias, str) or _sensitive.search(alias))
            for alias in names
        ):
            continue
        value = query.__dict__.get(name)
        if type(value) is str:
            if (
                len(value) > 128
                or not value.isprintable()
                or value.lower().startswith(("bearer ", "basic "))
            ):
                continue
        elif type(value) is float:
            if not math.isfinite(value):
                continue
        elif value is not None and type(value) not in (int, bool):
            continue
        result[name] = value
    return result


class RequestContext(Contract):
    """Correlate one HTTP operation with tracing and restricted audit records.

    Args:
        request_id: Server-generated request identifier.
        trace_id: Active trace ID when available.
        started_at: UTC start timestamp.
        method: HTTP method.
        route: Bounded route label.
        actor_id: Authorized audit identity.
        tenant_id: Optional audit tenant.
    """

    request_id: str
    trace_id: str | None
    started_at: datetime
    method: str
    route: str
    actor_id: str | None = None
    tenant_id: str | None = None


class AuditEvent(Contract):
    """Record a request lifecycle transition for the host audit sink.

    Args:
        event: Start, stream open or completion.
        context: Server correlation and authorized identity.
        arguments: Explicitly approved scalar arguments.
        live: Whether the stream follows edits.
        resumed: Whether a receipt was supplied.
        status: HTTP response status when known.
        outcome: Terminal classification.
        duration_seconds: Elapsed request time.
        first_frame_seconds: Delay to the first completed frame.
        frames: Delivered frame count.
        bytes_sent: Response body bytes.
        rows_sent: Delivered row count.
    """

    event: Literal["request.started", "subscription.opened", "request.finished"]
    context: RequestContext
    arguments: dict[str, Scalar] = Field(default_factory=dict)
    live: bool | None = None
    resumed: bool = False
    status: int | None = None
    outcome: Outcome | None = None
    duration_seconds: float | None = None
    first_frame_seconds: float | None = None
    frames: int = 0
    bytes_sent: int = 0
    rows_sent: int = 0


type AuditSink = Callable[[AuditEvent], None]
_context: ContextVar[RequestContext | None] = ContextVar("projection_request", default=None)


def current_request() -> RequestContext | None:
    """Look up request metadata in the calling context.

    Returns:
        The current HTTP request metadata, or None outside request handling.
    """
    return _context.get()


@contextmanager
def request_context(context: RequestContext) -> Iterator[None]:
    token = _context.set(context)
    try:
        yield
    finally:
        _context.reset(token)


_audit_logger = logging.getLogger("projection_kit.audit")


def log_audit(event: AuditEvent) -> None:
    """Send one allowlisted event to the application's audit logger at INFO."""
    if not _audit_logger.isEnabledFor(logging.INFO):
        return
    _audit_logger.info(
        event.event, extra={"event": event.event, "audit": event.model_dump(mode="json")}
    )
