"""Deliver one authorized current-state view to an application-owned destination."""

from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable, Coroutine
from contextlib import AbstractAsyncContextManager, aclosing
from typing import Any, Protocol

from pydantic import BaseModel

from ..contracts.errors import ReplayError
from ..contracts.models import Cursor, Frame, Scope, continues_snapshot
from ..publication.live import Projection

__all__ = ["Destination", "deliver"]


class Destination[T: BaseModel](Protocol):
    """Store an independent cursor for one view. Use one worker per destination."""

    async def checkpoint(self) -> Cursor | None:
        """Read durable progress before starting or retrying delivery.

        Returns:
            The last atomically applied cursor, or None to bootstrap an empty mirror.
        """
        ...

    def transaction(
        self, previous: Cursor | None, through: Cursor, *, replace: bool
    ) -> AbstractAsyncContextManager[Callable[[Frame[T]], Awaitable[None]]]:
        """Stage one delta or an entire replacement, including an empty view.

        Args:
            previous: Expected durable progress. Reject a concurrent change.
            through: Cursor to commit with the rows only on successful exit.
            replace: Reconcile all keys when true. Otherwise apply upserts and removals.

        Returns:
            An async context yielding an awaited frame writer. Roll back on error or
            cancellation. Never suppress exceptions or mutate shared frames.
        """
        ...


class ManagedDestination(ABC):
    """Opt into worker ownership around the shared snapshot and replay consumer."""

    @abstractmethod
    async def _run(
        self,
        source: type[BaseModel],
        consume: Callable[[bool], Coroutine[Any, Any, Cursor]],
        live: bool,
    ) -> Cursor:
        """Run the consumer and join all owned work before returning its committed cursor."""
        ...


async def deliver[T: BaseModel](
    projection: Projection[T], scope: Scope, destination: Destination[T], *, live: bool = False
) -> Cursor:
    """Catch up one mirror, optionally following changes until cancelled.

    Args:
        projection: Open publisher. Keep it alive until the consumer exits.
        scope: Trusted grant for this consumer. Stop and reopen on grant changes.
        destination: Exclusive owner of this view and its committed checkpoint.
        live: Follow changes after catch-up. Run independent destinations in separate tasks.

    Returns:
        The last committed position after finite catch-up. No rows may have changed.

    Raises:
        ReplayError: The stream ended early or supplied inconsistent progress.
        WriterUnavailable: The publisher retired. Reopen it before resuming.

    Destination errors propagate. Restart with the same destination to reload committed
    progress. Intermediate edits may coalesce. This is a state mirror, not an event log.
    """
    if isinstance(destination, ManagedDestination):
        return await destination._run(
            projection.contracts.model,
            lambda follow: _consume(projection, scope, destination, follow),
            live,
        )
    return await _consume(projection, scope, destination, live)


async def _consume[T: BaseModel](
    projection: Projection[T], scope: Scope, destination: Destination[T], live: bool
) -> Cursor:
    """Apply complete scoped transactions through the same loop for every destination."""
    previous = await destination.checkpoint()
    read = projection.watch if live else projection.catchup
    binding = projection.binding(scope)
    async with aclosing(read(scope, previous)) as stream:
        async for frame in stream:
            through = frame.through
            if through.binding != binding:
                raise ReplayError("unexpected destination binding")
            if previous is not None and previous.binding == binding and through.seq < previous.seq:
                raise ReplayError("destination snapshot regressed")
            if frame.start is not None:
                if previous is None or previous.binding != binding or previous.seq != frame.start:
                    raise ReplayError("destination replay gap")
                if through == previous:
                    continue
            elif frame.chunk is not None and frame.chunk.index != 0:
                raise ReplayError("missing initial snapshot chunk")
            async with destination.transaction(
                previous, through, replace=frame.start is None
            ) as write:
                while True:
                    await write(frame)
                    if frame.commit_cursor is not None:
                        break
                    following = await anext(stream, None)
                    if following is None or not continues_snapshot(frame, following):
                        raise ReplayError("incomplete destination snapshot")
                    frame = following
                    del following
                projection.ensure_active()
            previous = through
            del frame
    if previous is None or live:
        raise ReplayError("destination stream ended early")
    return previous
