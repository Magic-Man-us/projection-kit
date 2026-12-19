"""Publish from a synchronous journal and spool snapshots before yielding."""

import logging
from collections.abc import AsyncGenerator, Iterable
from contextlib import aclosing
from itertools import batched
from tempfile import TemporaryFile
from time import time_ns
from uuid import uuid4

from pydantic import BaseModel

from ..configuration import defaults
from ..contracts.errors import ReplayError, WriterUnavailable
from ..contracts.models import Change, Chunk, Cursor, Frame, Observation, Row, Scope
from ..observability.logs import record
from ..observability.signals import Operation, telemetry
from ..storage.base import Storage
from .snapshots import SnapshotProjection

__all__ = ["Engine"]

logger = logging.getLogger(__name__)


class Engine[T: BaseModel](SnapshotProjection[T]):
    """Publish from a synchronous journal with async subscriptions.

    Args:
        journal: Open, exclusively owned Storage. Keep it open for the engine lifetime.
        capacity: Number of recent changes available for in-memory replay.
        chunk_size: Maximum rows in each catchup snapshot frame.

    Raises:
        ValueError: Capacity or chunk size is not a positive integer.
    """

    def __init__(
        self,
        journal: Storage[T],
        capacity: int = defaults.CAPACITY,
        *,
        chunk_size: int = defaults.CHUNK_SIZE,
    ):
        from ..recovery.metadata import CheckpointStore

        defaults.positive_int("chunk_size", chunk_size)
        self._size = chunk_size

        self.journal = journal
        super().__init__(journal.model, journal.generation, journal.head, capacity)
        if isinstance(journal, CheckpointStore):
            self._repair_db = journal

    def ensure_active(self) -> None:
        """Check that this writer can still serve requests.

        Raises:
            WriterUnavailable: The engine retired or the journal closed. Reopen the projection.
        """
        super().ensure_active()
        # A directly owned journal may be closed outside open_projection.
        if getattr(self.journal, "closed", False) is True:
            raise WriterUnavailable("journal closed, reopen the projection")

    @property
    def watermark(self) -> int:
        """Return the persisted source checkpoint used to resume ingestion."""
        return self.journal.watermark

    async def _inventory(self) -> dict[str, Row[T]]:
        return {row.key: row for row in self.journal.rows()}

    def apply(self, batch: Iterable[Observation[T]], mark: int | None = None) -> int:
        """Synchronously persist and publish a local batch.

        Args:
            batch: Source observations. Only the newest revision per key can win.
            mark: Source checkpoint to persist with the batch. None leaves it unchanged.

        Returns:
            Count of changed rows. Duplicate observations and checkpoint-only writes
            do not advance the projection sequence.

        Raises:
            RevisionConflict: The same key and revision have contradictory values.
            WriterUnavailable: The writer has been retired. Reopen before retrying.
        """
        started_ns = time_ns()
        with telemetry()._operation(Operation.COMMIT):
            self.ensure_active()
            return self._publish_committed(self.journal.apply(batch, mark), started_ns)

    async def commit(self, batch: Iterable[Observation[T]], mark: int | None = None) -> int:
        """Commit through the local synchronous journal on the calling thread.

        Args:
            batch: Source observations. Only the newest revision per key can win.
            mark: Source checkpoint to persist with the batch. None leaves it unchanged.

        Returns:
            Count of changed rows. Duplicate observations and checkpoint-only writes
            do not advance the projection sequence.

        Raises:
            RevisionConflict: The same key and revision have contradictory values.
            WriterUnavailable: The writer has been retired. Reopen before retrying.
        """
        return self.apply(batch, mark)

    async def catchup(self, scope: Scope, cursor: Cursor | None = None) -> AsyncGenerator[Frame[T]]:
        """Replay to the current head, falling back to a scoped snapshot.

        Args:
            scope: Server-authorized reader and topic grants.
            cursor: Last locally committed position. Omit for a complete snapshot.

        Yields:
            One or more ordered delta frames or a complete replacement snapshot.

        Raises:
            ReplayError: Snapshot materialization was incomplete. Keep the previously committed
                cursor.
        """
        self.ensure_active()
        end = Cursor(binding=self.binding(scope), seq=self.head)
        delta = self._resume(scope, cursor, end)
        if delta is not None:
            yield delta
            return
        # Only a stream handed to a caller can suspend between SQLite pages.
        async with aclosing(self._snapshot_frames(scope, end)) as pages:
            frame = await anext(pages, None)
            if frame is None:
                raise ReplayError("incomplete snapshot")
            if frame.chunk is None:
                yield frame
                return
            with TemporaryFile("w+b") as spool:
                while frame is not None:
                    spool.write(frame.model_dump_json(round_trip=True).encode() + b"\n")
                    frame = await anext(pages, None)
                spool.seek(0)
                for line in spool:
                    self.ensure_active()
                    yield self.contracts.frame.model_validate_json(line)

    async def _snapshot_frames(self, scope: Scope, end: Cursor) -> AsyncGenerator[Frame[T]]:
        """Read local pages without suspension. Only the internal collector may consume directly."""
        groups = batched(self._visible(scope), self._size)
        current = next(groups, ())
        following = next(groups, None)
        if following is None:
            yield self._snapshot_frame(end, current)
            return
        snapshot = uuid4().hex
        index = 0
        while True:
            chunk = Chunk(snapshot=snapshot, index=index, final=following is None)
            yield self._snapshot_frame(end, current, chunk)
            if following is None:
                return
            current, following = following, next(groups, None)
            index += 1

    def _visible(self, scope: Scope) -> Iterable[Row[T]]:
        return (r for r in self.journal.rows() if scope.topics & r.topics)

    async def _journal_range(self, start: int, end: int) -> list[Change[T]] | None:
        return self.journal.read(start, end)

    def _expired(self, seq: int) -> bool:
        retention = getattr(self.journal, "retention", None)
        return isinstance(retention, int) and seq < self._ring.floor and self.head - seq > retention

    async def collect(self, scope: Scope, cursor: Cursor | None = None) -> Frame[T]:
        """Collect the embedded view directly without staging a streamed snapshot.

        Args:
            scope: Server-authorized reader and topic grants.
            cursor: Last applied cursor. Omit for a full snapshot.

        Returns:
            One complete frame, identical to the synchronous sync method.
        """
        return self.sync(scope, cursor)

    def sync(self, scope: Scope, cursor: Cursor | None = None) -> Frame[T]:
        """Materialize a small authorized view in a single frame.

        Args:
            scope: Server-authorized reader and topic grants.
            cursor: Last locally committed position. Omit for a complete snapshot.

        Returns:
            A delta when replay is possible, otherwise the entire visible snapshot.
            Use catchup for large views that need chunking.
        """
        self.ensure_active()
        end = Cursor(binding=self.binding(scope), seq=self.head)
        return self._resume(scope, cursor, end) or self._snapshot_frame(end, self._visible(scope))

    def _resume(self, scope: Scope, cursor: Cursor | None, end: Cursor) -> Frame[T] | None:
        with telemetry()._operation(Operation.REPLAY):
            if cursor and cursor.binding == end.binding and cursor.seq <= end.seq:
                source = "ring"
                changes = self._ring.read(cursor.seq, end.seq)
                if changes is None:
                    record(
                        logger,
                        logging.DEBUG,
                        "replay.journal",
                        "Ring miss, reading journal",
                        after_seq=cursor.seq,
                        head=end.seq,
                    )
                    source = "journal"
                    changes = self.journal.read(cursor.seq, end.seq)
                if changes is not None:
                    telemetry()._count("replay", source=source)
                    return self._delta(scope, cursor.seq, end, changes)
            telemetry()._count("replay", source="snapshot" if cursor else "initial")
            if cursor is not None:
                record(
                    logger,
                    logging.INFO,
                    "replay.snapshot",
                    "Replacing unavailable or incompatible projection",
                    head=end.seq,
                )
            return None
