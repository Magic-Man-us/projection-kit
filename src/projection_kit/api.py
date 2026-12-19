"""The only HTTP boundary. Applications own credentials, grants, query and row schemas."""

import asyncio
import hashlib
import hmac
import json
import logging
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import aclosing
from dataclasses import dataclass
from functools import partial, reduce
from operator import or_
from time import perf_counter
from typing import TYPE_CHECKING, Annotated, Protocol, cast

if TYPE_CHECKING:
    from typing_extensions import TypeForm

from pydantic import BaseModel, TypeAdapter, WrapValidator

from ._recovery.delivery import DeliveryPlan, Message
from ._recovery.protocol import Answer
from ._recovery.stream import Pending, Session
from ._sse import EventEncoder
from ._sync.receipts import channel_key, valid
from .catalog import Catalog
from .engine import Projection, _Reader
from .errors import ProjectionError, _optional, retryable
from .models import Resume, Scope, _require_model, _specialize
from .multiplex import merge
from .observability import AuditSink, Telemetry, telemetry
from .observability.context import log_audit, request_context
from .observability.logs import failure
from .observability.middleware import Exchange, ObservabilityMiddleware
from .observability.signals import Operation
from .timing import _DEFAULT_STREAM, StreamSettings
from .wire import ErrorEnvelope as ErrorEnvelope
from .wire import (
    MultiRequest,
    Selection,
    _request_model,
    _schemas,
)
from .wire import ProjectedError as ProjectedError
from .wire import ProjectedResponse as ProjectedResponse
from .wire import RequestEnvelope as RequestEnvelope
from .wire import ResponseEnvelope as ResponseEnvelope

with _optional("http", "fastapi", "starlette"):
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

_empty_catalog = Catalog(fields=())
logger = logging.getLogger(__name__)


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


class Authorize[Q: BaseModel](Protocol):
    """Return a trusted scope for a principal and validated selection, or deny with None."""

    async def __call__(self, principal: str, query: Q, /) -> Scope | None:
        """Derive current grants on the server. Recheck access on every delivery.

        Args:
            principal: Verified identity returned by the host's identify dependency.
            query: Validated selection requested by this subscriber.

        Returns:
            The permitted Scope for this reader, or None to deny the selection.
            An empty set of topics grants access to zero rows.
        """
        ...


def _error(status: int, error: ErrorEnvelope) -> JSONResponse:
    headers = {"Cache-Control": "no-store"}
    return JSONResponse(error.model_dump(mode="json"), status_code=status, headers=headers)


def _handle_failure(exc: Exception, exchange: Exchange) -> ErrorEnvelope:
    """Classify and log once. The caller only encodes the result for its response phase."""
    started = exchange.status is not None
    retry = retryable(exc)
    exchange.pending = None
    exchange.outcome = "unavailable" if retry else "internal_error"
    failure(logger, "stream.failed" if started else "request.failed", exc, will_retry=retry)
    return ErrorEnvelope(
        request_id=exchange.envelope_id if retry or started else None,
        code=exchange.outcome,
        retryable=retry,
    )


def _failed_request(exc: Exception, exchange: Exchange) -> JSONResponse:
    error = _handle_failure(exc, exchange)
    return _error(503 if error.retryable else 500, error)


type Delivery = Callable[[], Awaitable[str | ErrorEnvelope]]


@dataclass(frozen=True, slots=True)
class _Stream:
    scope: Scope
    events: AsyncGenerator[Delivery]


@dataclass(frozen=True, slots=True)
class Channel:
    """Build a channel with channel() and pass it to create_multiplex_app().

    Args:
        name: Unique projection identifier.
        catalog: Approved local filter fields.
        request: Tagged selection model.
        response: Tagged delivery model.
        open: Internal factory for a grant-checked stream.
    """

    name: str
    catalog: Catalog
    request: type[BaseModel]
    response: type[BaseModel]
    open: Callable[
        [
            BaseModel,
            Resume | None,
            str,
            bytes,
            StreamSettings,
            bool,
            bool,
            Exchange,
            Session | None,
        ],
        Awaitable[_Stream | ErrorEnvelope],
    ]


def channel[Q: BaseModel, T: BaseModel](
    name: str,
    engine: Projection[T],
    query: type[Q],
    authorize: Authorize[Q],
    *,
    catalog: Catalog = _empty_catalog,
    share_payloads: bool = False,
) -> Channel:
    """Bind one dataset for create_multiplex_app without starting a worker.

    Args:
        name: Unique identifier of at most 64 characters. Pass the same name
            to ProjectionClient.subscribe in the workspace.
        engine: Open projection owned by the host for the stream's lifetime.
        query: Pydantic model validating each subscriber's query.
        authorize: Resolve the authenticated principal and query to a Scope
            or return None to deny access. All channels must agree on the
            reader and tenant, but each can grant different topics.
        catalog: Queryable fields for local reads. Defaults to an empty catalog.
        share_payloads: Reuse encoded data across readers. Defaults to False.
            Enable only for deterministic, reader-independent validation and serialization.

    Returns:
        Channel registration for one named subscription.

    Raises:
        TypeError: The query is not a concrete Pydantic model class or
            share_payloads is not a boolean.
        ValueError: The channel name or catalog is invalid.
    """
    if not name:
        raise ValueError("a channel name is required")
    return _bind(name, engine, query, authorize, catalog=catalog, share_payloads=share_payloads)


def _bind[Q: BaseModel, T: BaseModel](
    name: str,
    engine: Projection[T],
    query: type[Q],
    authorize: Authorize[Q],
    *,
    catalog: Catalog = _empty_catalog,
    share_payloads: bool = False,
) -> Channel:
    """Build channel schemas once, then authorize every subscription independently.

    The prepared stream belongs to one principal and grant. Only deterministic
    payloads may be shared across readers with equivalent visibility."""
    _require_model(query, "query")
    catalog.validate_model(engine.contracts.model)
    if type(share_payloads) is not bool:
        raise TypeError("share_payloads must be a boolean")
    request_type: type[BaseModel]
    response_type: type[BaseModel]
    if name:
        request_type, response_type = _schemas(name, query, engine.contracts.model)
    else:
        request_type = _specialize(RequestEnvelope, query)
        response_type = _specialize(ResponseEnvelope, engine.contracts.model)

    schema = hashlib.sha256(
        json.dumps(
            engine.contracts.model.model_json_schema(mode="serialization"), sort_keys=True
        ).encode()
    ).digest()
    encoder = EventEncoder[T](response_type, name, share_payloads)

    async def prepare(
        data: BaseModel,
        receipt: Resume | None,
        principal: str,
        key: bytes,
        timing: StreamSettings,
        live: bool,
        retry_channels: bool,
        exchange: Exchange,
        session: Session | None = None,
    ) -> _Stream | ErrorEnvelope:
        if not isinstance(data, query):
            raise TypeError("unexpected validated query type")
        if not name:
            engine.ensure_active()

        async def grant() -> Scope | None:
            try:
                async with asyncio.timeout(timing.heartbeat if name else None):
                    return await authorize(principal, data)
            except asyncio.CancelledError as exc:
                task = asyncio.current_task()
                if task is None or task.cancelling():
                    raise
                raise ProjectionError("authorization interrupted") from exc

        rid = exchange.envelope_id
        assert rid is not None
        with telemetry().operation(Operation.AUTHORIZE):
            scope = await grant()
        if scope is None:
            return ErrorEnvelope(request_id=rid, code="unauthorized")
        if session:
            key = hmac.digest(
                key,
                (b"projection-kit/py-repair-v1/" if session.typed else b"projection-kit/repair-v1/")
                + schema,
                "sha256",
            )
        cursor = receipt.cursor if receipt else None
        if receipt and not valid(key, receipt, engine.binding(scope)):
            return ErrorEnvelope(request_id=rid, code="invalid_cursor")

        plan = DeliveryPlan(engine, name, scope, rid, key, live, timing, cursor, session)
        return _Stream(scope, _deliveries(plan, encoder, grant, retry_channels, exchange))

    return Channel(name, catalog, request_type, response_type, prepare)


async def _deliveries[T: BaseModel](
    plan: DeliveryPlan[T],
    encoder: EventEncoder[T],
    grant: Callable[[], Awaitable[Scope | None]],
    retry_channels: bool,
    exchange: Exchange,
) -> AsyncGenerator[Delivery]:
    """Refresh grants after dequeue and retry only the interrupted channel."""
    timing = plan.timing
    delay = timing.retry_initial
    interrupted = False

    async def unavailable(exc: Exception) -> str:
        nonlocal interrupted
        if not retry_channels or not retryable(exc):
            raise exc
        interrupted = True
        return _named(_handle_failure(exc, exchange), plan.name).sse()

    async def deliver(message: Message[T]) -> str | ErrorEnvelope:
        try:
            started = perf_counter()
            refreshed = await grant()
            telemetry().seconds(
                Operation.AUTHORIZE, perf_counter() - started, outcome="ok", phase="refresh"
            )
            if refreshed != plan.scope:
                exchange.outcome = "access_changed"
                return ErrorEnvelope(request_id=plan.request_id, code="access_changed")
            return encoder.event(message, plan, exchange)
        except Exception as exc:
            return await unavailable(exc)

    while True:
        if exchange.timing and plan.live:
            plan.reader = _Reader()
        interrupted = False
        try:
            async with aclosing(plan.messages(share_payloads=encoder.share_payloads)) as messages:
                async for message in messages:
                    yield partial(deliver, message)
                    # The multiplex pump resumes only after the send completes.
                    if not interrupted and plan.acknowledge(message):
                        delay = timing.retry_initial
                    del message
                    if interrupted:
                        break
        except Exception as exc:
            yield partial(unavailable, exc)
        if not interrupted:
            return
        await asyncio.sleep(delay)
        delay = timing.next_delay(delay)


def _named(error: ErrorEnvelope, name: str) -> ErrorEnvelope:
    if not name:
        return error
    return ProjectedError(
        projection=name, request_id=error.request_id, code=error.code, retryable=error.retryable
    )


async def _stream(
    sources: dict[str, AsyncGenerator[Delivery]], exchange: Exchange
) -> AsyncGenerator[str]:
    async with aclosing(merge(sources)) as events:
        async for ready in events:
            try:
                if isinstance(ready.item, Exception):
                    raise ready.item
                result = await ready.item()
            except Exception as exc:
                result = _handle_failure(exc, exchange)
            if isinstance(result, ErrorEnvelope):
                ready.retire()
                yield _named(result, ready.name).sse()
            else:
                yield result
            del ready, result


def create_app[Q: BaseModel, T: BaseModel](
    engine: Projection[T],
    query: type[Q],
    authorize: Authorize[Q],
    *,
    catalog: Catalog = _empty_catalog,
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
        [_bind("", engine, query, authorize, catalog=catalog, share_payloads=share_payloads)],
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


def _json_body(contract: "TypeForm[object]") -> object:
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
    stream = timing or _DEFAULT_STREAM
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
        request_type = _request_model([c.request for c in channels])
        response_type = reduce(or_, (c.response for c in channels)) | ProjectedError

    @app.exception_handler(RequestValidationError)
    async def invalid(request: Request, exc: RequestValidationError) -> JSONResponse:
        return _error(422, ErrorEnvelope(code="invalid_request"))

    @app.exception_handler(HTTPException)
    async def http_error(request: Request, exc: HTTPException) -> JSONResponse:
        response = _error(exc.status_code, ErrorEnvelope(code="http_error"))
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
            return _error(401, ErrorEnvelope(request_id=rid, code="unauthorized"))
        exchange.envelope_id = rid
        exchange.timing = request.headers.get("x-projection-timing") == "v1"
        session = Session.negotiate(pending, principal, request.headers)
        if isinstance(body, Answer):
            if not session or not session.accept(body):
                return _error(409, ErrorEnvelope(request_id=rid, code="invalid_request"))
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
                return _error(409 if opened.code == "invalid_cursor" else 401, _named(opened, name))
            actor = (opened.scope.reader, opened.scope.tenant_id)
            if identity is not None and actor != identity:
                return _error(401, ErrorEnvelope(request_id=rid, code="unauthorized"))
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
            async with aclosing(_stream(sources, exchange)) as frames:
                async for frame in frames:
                    yield frame
                    del frame

        return _Events(events(), exchange, stream.send_timeout)

    # FastAPI inspects the concrete runtime annotation when registering the route.
    sync.__annotations__["body"] = _json_body(cast("TypeForm[object]", request_type | Answer))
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
