"""Pydantic sync contracts shared by HTTP servers and local clients."""

from collections.abc import Sequence
from functools import reduce
from operator import or_
from typing import Annotated, Literal, Self, cast

from pydantic import BaseModel, Field, create_model, model_validator

from .identity import MAX_POSITION
from .models import Contract, Frame, Key, Resume, instance, specialize

__all__ = [
    "ErrorEnvelope",
    "MultiRequest",
    "ProjectedError",
    "ProjectedResponse",
    "RequestEnvelope",
    "ResponseEnvelope",
    "Selection",
]


class RequestEnvelope[Q: BaseModel](Contract):
    """Request a snapshot or resume a single authorized subscription.

    Args:
        request_id: Caller correlation ID of 1 to 128 characters.
        data: Application query validated by the channel's query model.
        resume: Last committed signed receipt. Omit for a fresh snapshot.
        live: Keep streaming after catch-up (default True).
        include_catalog: Request field metadata before rows (default False).
    """

    request_id: Key = Field(max_length=128)
    data: Annotated[Q, instance]
    resume: Resume | None = None
    live: bool = True
    include_catalog: bool = False


class ResponseMetadata(Contract):
    """Reader-specific fields kept separate from reusable row data."""

    request_id: Key
    resume: Resume | None
    commit_started_ns: int | None = Field(default=None, gt=0, le=MAX_POSITION)


class ResponseEnvelope[T: BaseModel](ResponseMetadata):
    """Apply a single data event to the matching local replica.

    Args:
        request_id: Correlation ID of the original request.
        data: Typed frame containing changed rows or a snapshot chunk.
        resume: Signed receipt to persist atomically with the completed frame.
            None on intermediate chunks, which must remain staged.
        commit_started_ns: Optional publisher timestamp in Unix nanoseconds
            for latency measurement. Never use it as a record revision.
    """

    data: Frame[T]


class ErrorEnvelope(Contract):
    """Describe a rejected request or a stream failure without provider details.

    Args:
        request_id: Original correlation ID if known, otherwise None.
        code: Stable category for choosing recovery or reporting a denial.
        retryable: Whether a transient failure permits retry (default False).
            An invalid cursor requires a new authorized bootstrap.
    """

    request_id: str | None = None
    code: Literal[
        "unauthorized",
        "invalid_request",
        "invalid_cursor",
        "access_changed",
        "unavailable",
        "internal_error",
        "http_error",
    ]
    retryable: bool = False

    @property
    def _retry_channel(self) -> bool:
        return self.retryable and self.code == "unavailable"

    def sse(self) -> str:
        """Encode the failure for an SSE stream.

        Returns:
            An error event with the serialized envelope on its data line and a blank line
            terminating the event.
        """
        return f"event: error\ndata: {self.model_dump_json()}\n\n"


class Selection[Q: BaseModel](Contract):
    """Select one named dataset inside a multiplexed request.

    Args:
        projection: Server-registered channel name.
        data: Application query for this channel only.
        resume: Last committed receipt for this dataset, or None to bootstrap.
    """

    projection: Key
    data: Annotated[Q, instance]
    resume: Resume | None = None


MAX_SUBSCRIPTIONS = 32


class MultiRequest[S: Selection[BaseModel]](Contract):
    """Open one connection for datasets sharing the same reader and tenant.

    Args:
        request_id: Caller correlation ID of 1 to 128 characters.
        live: Stream changes after initial catch-up (default True).
        include_catalog: Request field metadata per channel (default False).
        retry_channels: Allow independent recovery on live streams (default False).
        subscriptions: Between 1 and 32 selections with distinct channel names.
    """

    request_id: Key = Field(max_length=128)
    live: bool = True
    include_catalog: bool = False
    retry_channels: bool = False
    subscriptions: list[S] = Field(min_length=1, max_length=MAX_SUBSCRIPTIONS)

    @model_validator(mode="after")
    def _distinct(self) -> Self:
        """Reject duplicate channel names before opening a stream.

        Returns:
            The request in the original subscription order.

        Raises:
            ValueError: A channel appears twice in the same request.
        """
        if len({s.projection for s in self.subscriptions}) != len(self.subscriptions):
            raise ValueError("duplicate projection")
        return self


class ProjectedResponse[T: BaseModel](ResponseEnvelope[T]):
    """Route a ResponseEnvelope to its named replica before committing.

    Args:
        projection: Channel name from the original selection.
        request_id: Correlation ID shared by this request's channels.
        data: Frame for this channel only.
        resume: Signed receipt for this replica, or None on intermediate chunks.
        commit_started_ns: Optional publisher timestamp in Unix nanoseconds.
    """

    projection: Key


class ProjectedError(ErrorEnvelope):
    """Identify the channel affected by a multiplexed stream error.

    Args:
        projection: Name of the affected dataset.
        request_id: Original correlation ID when available.
        code: Failure category from ErrorEnvelope.
        retryable: Whether this channel can retry (default False).
    """

    projection: Key


def validate_channel_name(name: str) -> None:
    if not name.isidentifier() or len(name) > 64:
        raise ValueError("channel name must be an identifier of at most 64 characters")


def schemas[Q: BaseModel, T: BaseModel](
    name: str, query: type[Q], model: type[T]
) -> tuple[type[Selection[Q]], type[ProjectedResponse[T]]]:
    """Generate matching request and response tags from a trusted registration."""
    validate_channel_name(name)
    tag = Literal[name]  # type: ignore[valid-type]
    return (
        create_model(
            f"{name}Selection", __base__=specialize(Selection, query), projection=(tag, ...)
        ),
        create_model(
            f"{name}Response", __base__=specialize(ProjectedResponse, model), projection=(tag, ...)
        ),
    )


def tagged(variants: Sequence[type[BaseModel]]) -> type[BaseModel]:
    union = reduce(or_, variants)
    return cast(type[BaseModel], Annotated[union, Field(discriminator="projection")])


def request_model(variants: Sequence[type[BaseModel]]) -> type[MultiRequest[Selection[BaseModel]]]:
    return specialize(MultiRequest, tagged(variants))
