"""Bind channel schemas and grant checks to per-reader delivery streams."""

import asyncio
import hashlib
import hmac
import json
import logging
from abc import ABC, abstractmethod
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import aclosing
from dataclasses import dataclass
from functools import partial
from time import perf_counter
from typing import Literal, Protocol

from pydantic import BaseModel

from ..configuration.timing import StreamSettings
from ..contracts.catalog import Catalog
from ..contracts.errors import ProjectionError, retryable
from ..contracts.models import Resume, Scope, require_model, specialize
from ..contracts.wire import (
    ErrorEnvelope,
    ProjectedError,
    RequestEnvelope,
    ResponseEnvelope,
    schemas,
)
from ..observability.logs import failure
from ..observability.middleware import Exchange
from ..observability.signals import Operation, telemetry
from ..publication.live import Projection, Reader
from ..recovery.delivery import DeliveryPlan, Message
from ..recovery.stream import Session
from ..synchronization.receipts import valid
from .multiplex import merge
from .sse import EventEncoder

__all__ = ["Authorize", "Channel", "channel"]

EMPTY_CATALOG = Catalog(fields=())
logger = logging.getLogger(__name__)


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


def handle_failure(exc: Exception, exchange: Exchange, *, terminal: bool = True) -> ErrorEnvelope:
    """Classify and log once. The caller only encodes the result for its response phase."""
    started = exchange.status is not None
    retry = retryable(exc)
    exchange.pending = None
    code: Literal["unavailable", "internal_error"] = "unavailable" if retry else "internal_error"
    if terminal:
        exchange.outcome = code
    failure(logger, "stream.failed" if started else "request.failed", exc, will_retry=retry)
    return ErrorEnvelope(
        request_id=exchange.envelope_id if retry or started else None,
        code=code,
        retryable=retry,
    )


type Delivery = Callable[[], Awaitable[str | ErrorEnvelope]]


@dataclass(frozen=True, slots=True)
class _Stream:
    scope: Scope
    events: AsyncGenerator[Delivery]


class Channel(ABC):
    """An opaque dataset registration from channel() for create_multiplex_app()."""

    __slots__ = ()

    @property
    @abstractmethod
    def name(self) -> str:
        """Dataset identifier that subscribers use to select the projection."""
        ...


@dataclass(frozen=True, slots=True)
class _Channel(Channel):
    _name: str
    _catalog: Catalog
    _request: type[BaseModel]
    _response: type[BaseModel]
    _open: Callable[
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

    @property
    def name(self) -> str:
        return self._name


def channel[Q: BaseModel, T: BaseModel](
    name: str,
    engine: Projection[T],
    query: type[Q],
    authorize: Authorize[Q],
    *,
    catalog: Catalog = EMPTY_CATALOG,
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
    return bind_channel(
        name, engine, query, authorize, catalog=catalog, share_payloads=share_payloads
    )


def bind_channel[Q: BaseModel, T: BaseModel](
    name: str,
    engine: Projection[T],
    query: type[Q],
    authorize: Authorize[Q],
    *,
    catalog: Catalog = EMPTY_CATALOG,
    share_payloads: bool = False,
) -> _Channel:
    """Build channel schemas once, then authorize every subscription independently.

    The prepared stream belongs to one principal and grant. Only deterministic
    payloads may be shared across readers with equivalent visibility."""
    require_model(query, "query")
    catalog.validate_model(engine.contracts.model)
    if type(share_payloads) is not bool:
        raise TypeError("share_payloads must be a boolean")
    request_type: type[BaseModel]
    response_type: type[BaseModel]
    if name:
        request_type, response_type = schemas(name, query, engine.contracts.model)
    else:
        request_type = specialize(RequestEnvelope, query)
        response_type = specialize(ResponseEnvelope, engine.contracts.model)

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
        with telemetry()._operation(Operation.AUTHORIZE):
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

    return _Channel(name, catalog, request_type, response_type, prepare)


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
        return channel_error(handle_failure(exc, exchange, terminal=False), plan.name).sse()

    async def deliver(message: Message[T]) -> str | ErrorEnvelope:
        try:
            started = perf_counter()
            refreshed = await grant()
            telemetry()._seconds(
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
            plan.reader = Reader()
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


def channel_error(error: ErrorEnvelope, name: str) -> ErrorEnvelope:
    if not name:
        return error
    return ProjectedError(
        projection=name, request_id=error.request_id, code=error.code, retryable=error.retryable
    )


async def stream_events(
    sources: dict[str, AsyncGenerator[Delivery]], exchange: Exchange
) -> AsyncGenerator[str]:
    """Resolve grants after dequeue and retire only the channel with a terminal failure.

    Yield one encoded event at a time. The pump can acknowledge a delivery only
    after the caller resumes this generator following a successful send.
    """
    async with aclosing(merge(sources)) as events:
        async for ready in events:
            try:
                if isinstance(ready.item, Exception):
                    raise ready.item
                result = await ready.item()
            except Exception as exc:
                result = handle_failure(exc, exchange)
            if isinstance(result, ErrorEnvelope):
                ready.retire()
                yield channel_error(result, ready.name).sse()
            else:
                yield result
            del ready, result
