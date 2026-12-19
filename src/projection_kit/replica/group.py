"""A request and its typed local destinations. See workspace for managed streaming and retries."""

from abc import ABC, abstractmethod
from collections.abc import Callable
from contextlib import AbstractContextManager, nullcontext
from dataclasses import dataclass

from pydantic import BaseModel, ConfigDict, JsonValue, RootModel, TypeAdapter, ValidationError

from ..contracts.errors import ReplayError
from ..contracts.identity import validated_identity
from ..contracts.models import Cursor, specialize
from ..contracts.wire import ProjectedError, ProjectedResponse, request_model, schemas, tagged
from ..observability.signals import duration
from ..recovery.protocol import Answer, ExchangeId, Offer, Patch
from .sqlite import Replica

__all__ = ["ReplicaBinding", "ReplicaGroup", "destination"]


class ReplicaBinding(ABC):
    """An opaque registration from destination() for one ReplicaGroup."""

    __slots__ = ()

    @property
    @abstractmethod
    def name(self) -> str:
        """Subscribed dataset name bound to the open local replica."""
        ...


@dataclass(frozen=True, slots=True)
class BoundReplica(ReplicaBinding):
    _name: str
    _request: type[BaseModel]
    _selection: Callable[[], BaseModel]
    _response: type[BaseModel]
    _commit: Callable[[BaseModel], bool]
    _clear: Callable[[], None]
    _answer: Callable[[Offer], Answer]
    _repair: Callable[[Offer, str | bytes], Cursor]
    _discard_staging: Callable[[], None]

    @property
    def name(self) -> str:
        return self._name


def query_data(query: BaseModel) -> RootModel[JsonValue]:
    """Freeze the exact JSON used for both the workspace key and every request.

    Keep existing field names when they round-trip. Retry with serialization
    aliases for models that accept only aliases, including nested queries.
    """
    data, _ = validated_identity(query, "subscription query")
    return RootModel[JsonValue](data)


def destination[T: BaseModel, Q: BaseModel](
    name: str, query: Q, replica: Replica[T]
) -> ReplicaBinding:
    """Register one replica for the lifetime of one identity and query.

    Args:
        name: Projection identifier registered by the host.
        query: Selection frozen as JSON. Lossy queries raise ValueError.
        replica: Dedicated open local store for this selection.

    Returns:
        A destination for ReplicaGroup. The caller keeps the replica open.

    Raises:
        ValueError: The name is invalid or the query cannot round-trip through JSON.
    """
    return bind_destination(name, query_data(query), replica)


def bind_destination[T: BaseModel](
    name: str,
    query: RootModel[JsonValue],
    replica: Replica[T],
    snapshot_slot: Callable[[], AbstractContextManager[None]] = nullcontext,
) -> BoundReplica:
    request, response = schemas(name, type(query), replica.model)

    def selection() -> BaseModel:
        replica.discard_staging()
        return request(projection=name, data=query, resume=replica.resume)

    def commit(message: BaseModel) -> bool:
        if not isinstance(message, response):
            raise ReplayError("unexpected projection response")
        if (message.resume is None) != (message.data.commit_cursor is None):
            raise ReplayError("unexpected or missing resume receipt")
        # A final snapshot verifies every installed row. Queue before BEGIN IMMEDIATE.
        final = message.data.start is None and message.resume is not None
        with snapshot_slot() if final else nullcontext():
            return replica._receive(message.data, message.resume, message.commit_started_ns)

    patch_type = specialize(Patch, replica.model)

    def repair(offer: Offer, data: str | bytes) -> Cursor:
        patch = patch_type.model_validate_json(data)
        replica._repair(offer, patch)
        return patch.resume.cursor

    return BoundReplica(
        name,
        request,
        selection,
        response,
        commit,
        replica.clear,
        replica._answer,
        repair,
        replica.discard_staging,
    )


class _PatchTag(ExchangeId):
    model_config = ConfigDict(extra="ignore")


class ReplicaGroup:
    """Route named events to a fixed set of open replicas.

    Args:
        *destinations: One positional destination per channel, created with
            destination(). Keep the replicas open for the lifetime of the group.
            Call request() again on reconnect to use their committed receipts.

    Raises:
        TypeError: A registration did not come from destination().
        ValueError: No destinations were supplied or channel names repeat.
    """

    def __init__(self, *destinations: ReplicaBinding):
        self._targets: dict[str, BoundReplica] = {}
        for binding in destinations:
            if not isinstance(binding, BoundReplica):
                raise TypeError("use destination() to register each replica")
            self._targets[binding.name] = binding
        if not destinations or len(self._targets) != len(destinations):
            raise ValueError("expected distinct destinations")
        self._request = request_model([d._request for d in self._targets.values()])
        self._responses: TypeAdapter[BaseModel] = TypeAdapter(
            tagged([d._response for d in self._targets.values()])
        )
        self._offers: dict[str, Offer] = {}
        self._active: set[str] = set()
        self._request_id: str | None = None
        self._retry_channels = False
        self.last_commit: tuple[str, Cursor] | None = None

    def request(
        self,
        request_id: str,
        *,
        live: bool = True,
        include_catalog: bool = False,
        retry_channels: bool = False,
    ) -> bytes:
        """Build a request after closing the previous stream.

        Args:
            request_id: Fresh correlation ID for this stream.
            live: Continue after catch-up.
            include_catalog: Request an initial catalog event.
            retry_channels: Allow independent retries of unavailable live channels.

        Returns:
            UTF-8 JSON bytes for POST /v1/sync, including the last committed receipt for each
            replica. Building a new request discards incomplete staging.

        Raises:
            ValueError: The request ID is empty or exceeds 128 characters.
        """
        body = self._request.model_validate(
            dict(
                request_id=request_id,
                live=live,
                include_catalog=include_catalog,
                retry_channels=retry_channels,
                subscriptions=[d._selection() for d in self._targets.values()],
            )
        )
        self.last_commit = None
        self._retry_channels = retry_channels and live
        self._offers.clear()
        self._request_id = request_id
        self._active = set(self._targets)
        return body.model_dump_json(
            round_trip=True, exclude=None if retry_channels else {"retry_channels"}
        ).encode()

    def apply(self, event: str, data: str | bytes) -> ProjectedError | None:
        """Route one decoded SSE event to its replica.

        Args:
            event: SSE event name, projection or error.
            data: Serialized event body for the active request.

        Returns:
            None for an applied or staged frame. For an error event, the channel failure with
            its retry flag. Check last_commit before recording progress.

        Raises:
            ReplayError: The event is unknown or belongs to another request or inactive channel.
            ValidationError: The payload does not match the registered response model.
        """
        self.last_commit = None
        if event == "projection":
            with duration("frame_decode"):
                message = self._responses.validate_json(data)
            if not isinstance(message, ProjectedResponse):
                raise ReplayError("unexpected response type")
            self._check(message.request_id, message.projection)
            # Even the first staged snapshot chunk supersedes a pending offer.
            self._offers.pop(message.projection, None)
            accepted = self._targets[message.projection]._commit(message)
            if accepted and message.resume is not None:
                self.last_commit = (message.projection, message.resume.cursor)
            return None
        if event != "error":
            raise ReplayError("unknown event")
        error = ProjectedError.model_validate_json(data)
        self._check(error.request_id, error.projection)
        self._offers.pop(error.projection, None)
        if self._retry_channels and error._retry_channel:
            self._targets[error.projection]._discard_staging()
            return error
        self._active.remove(error.projection)
        if error.code in ("unauthorized", "access_changed", "invalid_cursor"):
            self._targets[error.projection]._clear()
        return error

    def _rejected_projection(self, data: str | bytes) -> str:
        """Attribute a failed decode only if the frame itself and its routing are valid."""
        message = ProjectedResponse[RootModel[JsonValue]].model_validate_json(data)
        self._check(message.request_id, message.projection)
        return message.projection

    def _answer(self, data: str | bytes) -> Answer:
        """Bind a refinement to the same offer before comparing local branches.

        A second round needs a fresh nonce but identical bounds, root and
        branches. Keep only the offer that can authorize the next patch.
        """
        self.last_commit = None
        offer = Offer.model_validate_json(data)
        self._check(offer.request_id, offer.projection)
        previous = self._offers.get(offer.projection)
        if offer.detail:
            if (
                previous is None
                or previous.detail != {}
                or previous.nonce == offer.nonce
                or previous.base != offer.base
                or previous.through != offer.through
                or previous.root != offer.root
                or previous.branches != offer.branches
            ):
                raise ReplayError("unexpected refinement")
        elif previous is not None:
            raise ReplayError("duplicate repair offer")
        answer = self._targets[offer.projection]._answer(offer)
        self._offers[offer.projection] = (
            offer if answer.kind == "refine-v1" else offer.model_copy(update={"detail": None})
        )
        return answer

    def _patch(self, data: str | bytes) -> str | None:
        """Return the channel needing a snapshot if a solicited repair cannot be applied."""
        self.last_commit = None
        tag = _PatchTag.model_validate_json(data)
        self._check(tag.request_id, tag.projection)
        offer = self._offers.get(tag.projection)
        if offer is None or offer.detail == {} or tag.nonce != offer.nonce:
            raise ReplayError("unsolicited repair patch")
        del self._offers[tag.projection]
        try:
            cursor = self._targets[tag.projection]._repair(offer, data)
        except (ReplayError, ValidationError):
            return tag.projection
        self.last_commit = (tag.projection, cursor)
        return None

    def _check(self, request_id: str | None, name: str) -> None:
        if request_id != self._request_id or name not in self._active:
            raise ReplayError("event from an inactive stream")
