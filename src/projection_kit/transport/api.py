"""Build the FastAPI sync route and bound each SSE response write."""

import asyncio
import json
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import aclosing
from functools import reduce
from operator import or_
from typing import TYPE_CHECKING, Annotated, cast

if TYPE_CHECKING:
    from typing_extensions import TypeForm

from pydantic import BaseModel, TypeAdapter, WrapValidator

from ..configuration.timing import DEFAULT_STREAM, StreamSettings
from ..contracts.catalog import Catalog
from ..contracts.errors import optional_dependency
from ..contracts.wire import (
    ErrorEnvelope,
    MultiRequest,
    ProjectedError,
    ProjectedResponse,
    RequestEnvelope,
    ResponseEnvelope,
    Selection,
    request_model,
)
from ..observability import AuditSink, Telemetry, telemetry
from ..observability.context import log_audit, request_context
from ..observability.middleware import Exchange, ObservabilityMiddleware
from ..publication.live import Projection
from ..recovery.protocol import Answer
from ..recovery.stream import Pending, Session
from ..synchronization.receipts import channel_key
from .channels import (
    EMPTY_CATALOG,
    Authorize,
    Channel,
    Delivery,
    bind_channel,
    channel,
    channel_error,
    handle_failure,
    stream_events,
)

with optional_dependency("http", "fastapi", "starlette"):
    from fastapi import Depends, FastAPI, Request
    from fastapi.exceptions import RequestValidationError
    from fastapi.responses import JSONResponse, StreamingResponse
    from starlette.exceptions import HTTPException
    from starlette.types import Message as ASGIMessage
    from starlette.types import Send

__all__ = [
    "Authorize",
    "Channel",
    "ErrorEnvelope",
    "Identify",
    "ProjectedError",
    "ProjectedResponse",
    "RequestEnvelope",
    "ResponseEnvelope",
    "channel",
    "create_app",
    "create_multiplex_app",
]


class _Events(StreamingResponse):
    media_type = "text/event-stream"

    def __init__(self, events: AsyncGenerator[str], exchange: Exchange, send_timeout: float):
        self.send_timeout = send_timeout
        self.exchange = exchange
        self.events = events
        super().__init__(events, headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"})

    async def stream_response(self, send: Send) -> None:
        async def bounded(message: ASGIMessage) -> None:
            # Bound only blocked writes. Database queueing and idle heartbeats
            # do not spend the transport's send budget.
            try:
                async with asyncio.timeout(self.send_timeout):
                    await send(message)
            except TimeoutError as exc:
                self.exchange.outcome = "disconnected"
                raise OSError("SSE send timed out") from exc

        # An interrupted send must close the generator in its original task.
        with request_context(self.exchange.context):
            self.exchange.opened()
            async with aclosing(self.events):
                await super().stream_response(bounded)


type Identify = Callable[[Request], Awaitable[str | None]]


def error_response(status: int, error: ErrorEnvelope) -> JSONResponse:
    headers = {"Cache-Control": "no-store"}
    return JSONResponse(error.model_dump(mode="json"), status_code=status, headers=headers)


def _failed_request(exc: Exception, exchange: Exchange) -> JSONResponse:
    error = handle_failure(exc, exchange)
    return error_response(503 if error.retryable else 500, error)


def create_app[Q: BaseModel, T: BaseModel](
    engine: Projection[T],
    query: type[Q],
    authorize: Authorize[Q],
    *,
    catalog: Catalog = EMPTY_CATALOG,
    share_payloads: bool = False,
    identify: Identify,
    signing_key: bytes,
    heartbeat: float | None = None,
    timing: StreamSettings | None = None,
    audit_sink: AuditSink | None = log_audit,
    signals: Telemetry | None = None,
) -> FastAPI:
    """Serve a flat request with a single data field.

    Use create_multiplex_app for ProjectionClient, even with one dataset.
    Share only deterministic, reader-independent payloads.

    Args:
        engine: Projection that supplies snapshots, replay and live edits.
        query: Pydantic model for the application's subscription input.
        authorize: Await authorize(principal, query) to obtain the current Scope.
            Return None to deny access. Recheck grants on every call.
        catalog: Optional queryable fields to expose to workspace clients.
        share_payloads: Enable only for deterministic, reader-independent validation and serialization.
        identify: Async FastAPI dependency returning a verified principal or None
            to reject the request. For direct request access, import Request from
            fastapi and declare async def identify(request: Request) -> str | None.
            Without the annotation FastAPI expects a query parameter named request.
        signing_key: Stable secret of at least 32 bytes for resume receipts.
        heartbeat: Idle heartbeat in seconds (default 15, maximum 300).
        timing: Shared heartbeat and reconnect policy. Omit heartbeat when using timing.
        audit_sink: Synchronous callback for audit events. Defaults to INFO on
            projection_kit.audit. Pass None to skip audits while keeping diagnostics and metrics.
        signals: Host telemetry, defaulting to the active configuration.

    Returns:
        FastAPI application serving POST /v1/sync. A successful response
        streams SSE events. Authentication and validation failures before
        streaming return JSON. Handle error events even after HTTP 200.

    Raises:
        TypeError: The query model or payload sharing flag has the wrong type.
        ValueError: The catalog is incompatible, the key has fewer than 32 bytes,
            heartbeat is invalid, or both timing and heartbeat are set.
    """
    return _app(
        [
            bind_channel(
                "", engine, query, authorize, catalog=catalog, share_payloads=share_payloads
            )
        ],
        identify,
        signing_key,
        heartbeat,
        timing,
        audit_sink,
        signals,
    )


def create_multiplex_app(
    channels: Sequence[Channel],
    *,
    identify: Identify,
    signing_key: bytes,
    heartbeat: float | None = None,
    timing: StreamSettings | None = None,
    audit_sink: AuditSink | None = log_audit,
    signals: Telemetry | None = None,
) -> FastAPI:
    """Serve named projections through one typed POST /v1/sync stream.

    Use this factory for ProjectionClient. Match each channel name to subscribe().

    Args:
        channels: Nonempty collection of distinctly named projections.
        identify: Async FastAPI dependency returning a verified principal or None
            to reject the request. For direct request access, import Request from
            fastapi and declare async def identify(request: Request) -> str | None.
            Without the annotation FastAPI expects a query parameter named request.
        signing_key: Stable secret of at least 32 bytes for resume receipts.
        heartbeat: Idle heartbeat in seconds (default 15, maximum 300).
        timing: Shared heartbeat and reconnect policy. Omit heartbeat when using timing.
        audit_sink: Synchronous callback for audit events. Defaults to INFO on
            projection_kit.audit. Pass None to skip audits while keeping diagnostics and metrics.
        signals: Host telemetry, defaulting to the active configuration.

    Returns:
        FastAPI application serving POST /v1/sync. A successful response
        streams SSE events. Authentication and validation failures before
        streaming return JSON. Handle error events even after HTTP 200.

    Raises:
        ValueError: Channels are empty or names repeat, the key has fewer than
            32 bytes, heartbeat is invalid, or both timing and heartbeat are set.
    """
    if not channels or len({c.name for c in channels}) != len(channels):
        raise ValueError("expected distinct channels")
    return _app(channels, identify, signing_key, heartbeat, timing, audit_sink, signals)


def json_body(contract: "TypeForm[object]") -> object:
    """Use the same Pydantic JSON semantics for HTTP input and local round trips.

    FastAPI passes parsed JSON to body validators. Keep its generated request
    schema and validation errors while validating each model only once.
    """
    adapter: TypeAdapter[object] = TypeAdapter(contract)

    def validate(value: object, _handler: object) -> object:
        if not isinstance(value, dict):
            raise ValueError("expected a JSON request object")
        return adapter.validate_json(json.dumps(value, allow_nan=False))

    # Wrap the concrete type to preserve nested OpenAPI discriminators on Pydantic 2.10.
    # The adapter above runs the contract once, so do not invoke the Python handler.
    return Annotated[contract, WrapValidator(validate)]


def _app(
    channels: Sequence[Channel],
    identify: Identify,
    signing_key: bytes,
    heartbeat: float | None,
    timing: StreamSettings | None,
    audit_sink: AuditSink | None,
    signals: Telemetry | None,
) -> FastAPI:
    """Bind one sync route to the configured single or multiplexed request schema.

    Keep pending repair sessions local to this app. A reply must match the
    authenticated principal before it can resume a waiting stream."""
    if len(signing_key) < 32:
        raise ValueError("supply at least 32 random signing bytes")
    if heartbeat is not None:
        if timing is not None:
            raise ValueError("pass either timing or heartbeat")
        timing = StreamSettings(heartbeat=heartbeat)
    stream = timing or DEFAULT_STREAM
    app = FastAPI(title="Projection Kit")
    app.add_middleware(
        ObservabilityMiddleware,
        sink=audit_sink,
        signals=signals or telemetry(),
        on_failure=_failed_request,
    )
    pending: Pending = {}
    bindings = {c.name: c for c in channels}
    request_type = channels[0].request
    response_type: object = channels[0].response
    auth_error: object = ErrorEnvelope
    if channels[0].name:
        auth_error = ErrorEnvelope | ProjectedError
        request_type = request_model([c.request for c in channels])
        response_type = reduce(or_, (c.response for c in channels)) | ProjectedError

    @app.exception_handler(RequestValidationError)
    async def invalid(request: Request, exc: RequestValidationError) -> JSONResponse:
        return error_response(422, ErrorEnvelope(code="invalid_request"))

    @app.exception_handler(HTTPException)
    async def http_error(request: Request, exc: HTTPException) -> JSONResponse:
        response = error_response(exc.status_code, ErrorEnvelope(code="http_error"))
        # The host owns retry and challenge headers. We replaced the response body.
        for name, value in (exc.headers or {}).items():
            key = name.lower()
            if key in {"cache-control", "transfer-encoding", "etag"} or key.startswith("content-"):
                continue
            response.headers[name] = value
        return response

    async def sync(
        request: Request,
        body: RequestEnvelope[BaseModel] | MultiRequest[Selection[BaseModel]] | Answer,
        principal: Annotated[str | None, Depends(identify)],
    ) -> StreamingResponse | JSONResponse:
        """Stream authorized changes from a snapshot or a signed resume position.

        Set live to false for a finite catch-up. Save each completed frame and
        receipt together. HTTP 422 can indicate a request schema mismatch or
        a missing FastAPI dependency input. Check the operation parameters.
        """
        exchange: Exchange = request.state.projection_exchange
        rid = body.request_id
        if not principal or not principal.strip():
            return error_response(401, ErrorEnvelope(request_id=rid, code="unauthorized"))
        exchange.envelope_id = rid
        exchange.timing = request.headers.get("x-projection-timing") == "v1"
        session = Session.negotiate(pending, principal, request.headers)
        if isinstance(body, Answer):
            if not session or not session.accept(body):
                return error_response(409, ErrorEnvelope(request_id=rid, code="invalid_request"))
            return JSONResponse({"request_id": rid}, headers={"Cache-Control": "no-store"})
        if isinstance(body, RequestEnvelope):
            selections = [("", body.data, body.resume)]
        else:
            selections = [(s.projection, s.data, s.resume) for s in body.subscriptions]
        sources: dict[str, AsyncGenerator[Delivery]] = {}
        identity: tuple[str, str | None] | None = None
        for name, data, resume in selections:
            key = channel_key(signing_key, name)
            opened = await bindings[name].open(
                data,
                resume,
                principal,
                key,
                stream,
                body.live,
                isinstance(body, MultiRequest) and body.retry_channels and body.live,
                exchange,
                session,
            )
            if isinstance(opened, ErrorEnvelope):
                return error_response(
                    409 if opened.code == "invalid_cursor" else 401, channel_error(opened, name)
                )
            actor = (opened.scope.reader, opened.scope.tenant_id)
            if identity is not None and actor != identity:
                return error_response(401, ErrorEnvelope(request_id=rid, code="unauthorized"))
            identity = actor
            sources[name] = opened.events
        assert identity is not None
        exchange.authorize(
            *identity,
            body.data if isinstance(body, RequestEnvelope) else body,
            body.live,
            any(s[2] is not None for s in selections),
        )

        async def events() -> AsyncGenerator[str]:
            if body.include_catalog:
                fields = (
                    bindings[""].catalog.model_dump_json()
                    if isinstance(body, RequestEnvelope)
                    else json.dumps(
                        {k: bindings[k].catalog.model_dump(mode="json") for k in sources}
                    )
                )
                yield f"event: catalog\ndata: {fields}\n\n"
            async with aclosing(stream_events(sources, exchange)) as frames:
                async for frame in frames:
                    yield frame
                    del frame

        return _Events(events(), exchange, stream.send_timeout)

    # FastAPI inspects the concrete runtime annotation when registering the route.
    sync.__annotations__["body"] = json_body(cast("TypeForm[object]", request_type | Answer))
    app.add_api_route(
        "/v1/sync",
        sync,
        methods=["POST"],
        response_model=None,
        response_class=_Events,
        status_code=200,
        responses={
            200: {
                "model": response_type,
                "description": "SSE stream of authorized frames. Handle terminal error events after HTTP 200.",
                "content": {"text/event-stream": {}},
            },
            **{code: {"model": auth_error} for code in (401, 409)},
            **{code: {"model": ErrorEnvelope} for code in (422, 500, 503)},
        },
    )
    return app
