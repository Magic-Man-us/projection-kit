"""Bridge a committed, revision-ordered inventory to one dedicated projection."""

import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import Annotated, Protocol

from pydantic import BaseModel

from ..configuration.defaults import POLL_SECONDS, positive_int
from ..contracts.errors import RevisionConflict
from ..contracts.models import Contract, Key, Observation, PositivePosition, Row, instance
from ..observability.signals import Operation, telemetry
from ..publication.live import Projection
from .scheduling import _PollingJob

__all__ = ["ChangeFeed", "ChangeSource", "Revision"]


class Revision[S: BaseModel](Contract):
    """Describe one committed source record in a globally ordered feed.

    Args:
        key: Stable source record ID.
        revision: Positive position, strictly increasing across all keys.
        value: Full source model, or None to propagate a deletion.
    """

    key: Key
    revision: PositivePosition
    value: Annotated[S, instance] | None


class ChangeSource[S: BaseModel](Protocol):
    """Expose only committed revisions in strictly increasing visibility order."""

    async def read_after(self, mark: int, limit: int) -> tuple[Revision[S], ...]:
        """Read committed revisions in strictly increasing visibility order.

        Args:
            mark: Exclusive source position. Zero starts at the first record.
            limit: Maximum records to return, including any requested lookahead.

        Returns:
            The earliest outstanding revisions. A short tuple ends the current scan.
        """
        ...


class ChangeFeed[S: BaseModel, T: BaseModel](_PollingJob):
    """Replay committed source revisions into a dedicated projection.

    For in-process writes, drain on startup and use write for each transaction.
    Use run for a source updated by independent writers.

    Args:
        engine: Writer whose watermark tracks this feed's source position.
        source: Adapter exposing committed revisions in increasing order.
        transform: Map a key and non-deleted value to a Row with that key.
            Deletions bypass this callback.
        batch_size: Maximum records per commit. Reads request one extra to
            check the boundary between batches.
        interval: Minimum seconds between paced scan starts.
        max_batches_per_scan: Bound work per scan under continuous writes.
            Explicit drain calls continue until caught up.

    Raises:
        ValueError: Batch size or scan limit is not a positive integer, or
            the request interval is nonpositive or nonfinite.
    """

    def __init__(
        self,
        engine: Projection[T],
        source: ChangeSource[S],
        transform: Callable[[str, S], Row[T]],
        *,
        batch_size: int = 100,
        interval: float = POLL_SECONDS,
        max_batches_per_scan: int = 1000,
    ) -> None:
        super().__init__(engine.generation, interval)
        positive_int("batch_size", batch_size)
        positive_int("max_batches_per_scan", max_batches_per_scan)
        self.max_batches_per_scan = max_batches_per_scan
        self.engine = engine
        self.source = source
        self.transform = transform
        self.batch_size = batch_size

    @asynccontextmanager
    async def write[C](
        self, begin: Callable[[], AbstractAsyncContextManager[C]]
    ) -> AsyncIterator[C]:
        """Serialize a source transaction and drain after successful commit.

        Args:
            begin: Factory for an async transaction context. Allocate revisions
                inside the block while the feed lock is held.

        Yields:
            The source transaction. If draining fails after commit, resume with
            drain to avoid repeating the source write.
        """
        async with self._lock:
            self.engine.ensure_active()
            async with begin() as transaction:
                yield transaction
            await self._drain()

    async def scan(self) -> int:
        """Read a bounded set of source pages under the polling schedule.

        Returns:
            Number of changed projection rows across at most max_batches_per_scan batches. A
            checkpoint can advance even when this count is zero.

        Raises:
            RevisionConflict: The source exceeded the page limit or returned revisions out of
                order.
        """
        async with self._lock:
            await self._pace()
            return await self._drain(self.max_batches_per_scan)

    async def drain(self) -> int:
        """Process pending revisions immediately from the durable watermark.

        Returns:
            Total changed projection rows. The scan limit does not apply, so a continuously
            busy source can keep this call running.

        Raises:
            RevisionConflict: The source violated the page size or revision order contract.
        """
        async with self._lock:
            return await self._drain()

    async def _drain(self, remaining: int | None = None) -> int:
        total = 0
        with telemetry()._operation(Operation.POLL):
            while True:
                self.engine.ensure_active()
                mark = self.engine.watermark
                with telemetry()._operation(Operation.FETCH):
                    records = await self.source.read_after(mark, self.batch_size + 1)
                if len(records) > self.batch_size + 1:
                    raise RevisionConflict("inventory exceeded requested batch size")
                batch: list[Observation[T]] = []
                # Validate one extra position before a strict greater-than seek
                # could discard another row sharing the last committed revision.
                for item in records:
                    if item.revision <= mark:
                        raise RevisionConflict("inventory revisions must increase")
                    if len(batch) == self.batch_size:
                        break
                    mark = item.revision
                    row = None
                    if item.value is not None:
                        row = self.engine.contracts.row.model_validate(
                            self.transform(item.key, item.value)
                        )
                    batch.append(Observation[T](key=item.key, revision=mark, row=row))
                if batch:
                    total += await self.engine.commit(batch, mark)
                if remaining is not None:
                    remaining -= 1
                if len(records) <= self.batch_size or remaining == 0:
                    return total
                await asyncio.sleep(0)  # Let cancellation through even for synchronous stores.
