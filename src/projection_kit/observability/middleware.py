"""Pure ASGI. Forward bodies untouched and count successful sends, including long-lived SSE."""

import asyncio
import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from time import perf_counter
from uuid import uuid4

from opentelemetry import trace
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from pydantic import BaseModel

from ..contracts.errors import optional_dependency
from .context import (
    AuditEvent,
    AuditSink,
    Outcome,
    RequestContext,
    Scalar,
    _audit_logger,
    arguments,
    log_audit,
    request_context,
)
from .logs import failure
from .signals import Operation, Telemetry, _trace_guard, telemetry

__all__: tuple[str, ...] = ()

with optional_dependency("http", "starlette"):
    from starlette.datastructures import Headers, MutableHeaders
    from starlette.requests import ClientDisconnect
    from starlette.responses import Response
    from starlette.types import ASGIApp, Message, Receive, Scope, Send


def emit(sink: AuditSink, event: AuditEvent) -> None:
    try:
        sink(event)
    except Exception as exc:
        telemetry()._count("audit_failures")
        failure(logging.getLogger(__name__), "audit.failed", exc, will_retry=False)


@dataclass(slots=True)
class Exchange:
    context: RequestContext
    sink: AuditSink | None
    start: float
    args: dict[str, Scalar] = field(default_factory=dict)
    envelope_id: str | None = None
    live: bool | None = None
    resumed: bool = False
    timing: bool = False
    status: int | None = None
    outcome: Outcome | None = None
    first: float | None = None
    frames: int = 0
    sent: int = 0
    rows: int = 0
    pending: tuple[str, int] | None = None
    finished: bool = False

    def authorize(
        self, reader: str, tenant: str | None, query: BaseModel, live: bool, resumed: bool
    ) -> None:
        self.context = self.context.model_copy(update={"actor_id": reader, "tenant_id": tenant})
        if self.sink is not None:
            self.args = arguments(query)
        self.live = live
        self.resumed = resumed

    def opened(self) -> None:
        if self.sink is None:
            return
        emit(
            self.sink,
            AuditEvent(
                event="subscription.opened",
                context=self.context,
                arguments=self.args,
                live=self.live,
                resumed=self.resumed,
            ),
        )

    def finalize(self) -> None:
        elapsed = perf_counter() - self.start
        status = self.status or (499 if self.outcome in ("cancelled", "disconnected") else 500)
        result: Outcome = self.outcome or ("complete" if self.finished else "disconnected")
        labels = {"route": self.context.route, "status": str(status), "outcome": result}
        signals = telemetry()
        signals._count("requests", 1, **labels)
        signals._seconds(Operation.HTTP, elapsed, **labels)
        with _trace_guard():
            trace.get_current_span().set_attribute("projection.outcome", result)
        if result not in ("complete", "disconnected", "cancelled"):
            signals._count("errors", operation="request", reason=result)
            with _trace_guard():
                trace.get_current_span().set_status(trace.StatusCode.ERROR)
        if self.sink is None:
            return
        emit(
            self.sink,
            AuditEvent(
                event="request.finished",
                context=self.context,
                arguments=self.args,
                live=self.live,
                resumed=self.resumed,
                status=status,
                outcome=result,
                duration_seconds=elapsed,
                first_frame_seconds=self.first,
                frames=self.frames,
                bytes_sent=self.sent,
                rows_sent=self.rows,
            ),
        )


class ObservabilityMiddleware:
    def __init__(
        self,
        app: ASGIApp,
        *,
        sink: AuditSink | None,
        signals: Telemetry,
        on_failure: Callable[[Exception, Exchange], Response],
    ) -> None:
        self.on_failure = on_failure
        self.app = app
        self.sink = sink
        self.signals = signals

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Observe HTTP until the response stream ends, including failed sends.

        Use a server-generated request ID and bounded route labels. Only trace
        parentage crosses the boundary from incoming telemetry headers."""
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        # Never include raw paths, query strings, baggage or caller-supplied IDs.
        route = "/v1/sync" if scope["path"] == "/v1/sync" else "other"
        headers = Headers(scope=scope)
        carrier = {"traceparent": headers.get("traceparent", "")}
        parent = TraceContextTextMapPropagator().extract(carrier)
        with (
            self.signals.activate(),
            self.signals._operation(Operation.HTTP, parent=parent) as span,
        ):
            trace_id = 0
            with _trace_guard():
                trace_id = span.get_span_context().trace_id
            ctx = RequestContext(
                request_id=uuid4().hex,
                trace_id=trace.format_trace_id(trace_id) if trace_id else None,
                started_at=datetime.now(UTC),
                route=route,
                method=scope["method"][:16],
            )
            sink = self.sink
            if sink is log_audit and not _audit_logger.isEnabledFor(logging.INFO):
                sink = None
            exchange = Exchange(ctx, sink, perf_counter())
            scope.setdefault("state", {})["projection_exchange"] = exchange
            with _trace_guard():
                span.set_attribute("http.route", route)

            async def incoming() -> Message:
                message = await receive()
                if message["type"] == "http.disconnect" and not exchange.finished:
                    exchange.outcome = exchange.outcome or "disconnected"
                return message

            async def outgoing(message: Message) -> None:
                if message["type"] == "http.response.start":
                    exchange.status = message["status"]
                    with _trace_guard():
                        span.set_attribute("http.response.status_code", exchange.status)
                    MutableHeaders(scope=message)["X-Request-ID"] = ctx.request_id
                    if exchange.status >= 400 and exchange.outcome is None:
                        errors: dict[int, Outcome] = {
                            401: "denied",
                            403: "denied",
                            409: "invalid_cursor",
                            503: "unavailable",
                        }
                        exchange.outcome = errors.get(
                            exchange.status,
                            "internal_error" if exchange.status >= 500 else "invalid",
                        )
                started = perf_counter()
                try:
                    await send(message)
                except OSError:
                    exchange.outcome = "disconnected"
                    raise
                if message["type"] != "http.response.body":
                    return
                now = perf_counter()
                size = len(message.get("body", b""))
                exchange.sent += size
                exchange.finished = not message.get("more_body", False)
                self.signals._count("bytes", size, route=route)
                if exchange.pending is not None and size:
                    kind, rows = exchange.pending
                    exchange.pending = None
                    if exchange.first is None:
                        exchange.first = now - exchange.start
                        self.signals._seconds("first_frame", exchange.first)
                    exchange.rows += rows
                    exchange.frames += 1
                    self.signals._count("frames", kind=kind)
                    self.signals._seconds("delivery", now - started, kind=kind)

            with request_context(ctx):
                if sink is not None:
                    emit(sink, AuditEvent(event="request.started", context=ctx))
                try:
                    await self.app(scope, incoming, outgoing)
                except asyncio.CancelledError:
                    exchange.outcome = exchange.outcome or "cancelled"
                    raise
                except ClientDisconnect:
                    exchange.outcome = "disconnected"
                    raise
                except Exception as exc:
                    # Never attempt a second response after starting SSE or losing the socket.
                    if exchange.status is not None or exchange.outcome == "disconnected":
                        exchange.outcome = exchange.outcome or "internal_error"
                        raise
                    with request_context(exchange.context):
                        response = self.on_failure(exc, exchange)
                        await response(scope, incoming, outgoing)
                finally:
                    with request_context(exchange.context):
                        exchange.finalize()
