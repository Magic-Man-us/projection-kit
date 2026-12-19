"""Collect consistent snapshots and verify authorized checkpoints."""

import asyncio
from abc import abstractmethod
from collections.abc import AsyncGenerator, Iterable
from contextlib import aclosing
from threading import Event
from typing import Literal

from pydantic import BaseModel

from ..contracts.errors import ReplayError
from ..contracts.models import Contract, Cursor, Frame, Position, Row, Scope
from ..recovery.limits import Digest
from ..synchronization.tasks import run_owned
from .live import Projection

__all__ = ["Checkpoint", "SnapshotProjection"]


class Checkpoint(Contract):
    """Immutable local evidence for one authorized projection snapshot.

    Args:
        scope: Trusted reader grant used to select rows. Keep this object local.
        cursor: Generation and reader binding with the included journal sequence.
        watermark: Source progress captured with the cursor.
        row_count: Number of visible rows.
        root: Hexadecimal Merkle root using Python replica repair encoding.
        digest_format: Protocol identifier for comparing like encodings.
    """

    scope: Scope
    cursor: Cursor
    watermark: Position
    row_count: Position
    root: Digest
    digest_format: Literal["py-v1"] = "py-v1"

    async def verify[TModel: BaseModel](
        self, *, rows: Iterable[Row[TModel]], through: Cursor
    ) -> bool:
        """Compare an independent complete materialization with this frozen checkpoint.

        Args:
            rows: Authorized rows in any order, safe to consume on a worker thread.
                Cancellation waits for an active read to finish. Bound blocking reads
                at the source before passing the iterator.
            through: Exact applied cursor for these rows.

        Returns:
            True when both count and typed Merkle root agree.

        Raises:
            asyncio.CancelledError: Cancellation propagates after any active worker read finishes.
            ValueError: Wrong cursor, duplicate or invisible keys, unsupported
                values or exhausted repair budgets. Never infer a match on error.
        """
        from ..recovery.index import Index

        if through != self.cursor:
            raise ValueError("checkpoint cursor mismatch")

        stop = Event()

        def compare() -> bool:
            seen: set[str] = set()

            def unique() -> Iterable[Row[TModel]]:
                iterator = iter(rows)
                while not stop.is_set():
                    try:
                        row = next(iterator)
                    except StopIteration:
                        return
                    if stop.is_set():
                        break
                    if row.key in seen:
                        raise ValueError("duplicate checkpoint key")
                    seen.add(row.key)
                    yield row
                raise asyncio.CancelledError

            index = Index.build(self.scope, unique(), typed=True)
            return len(seen) == self.row_count and index.root == self.root

        return await run_owned(compare, on_cancel=stop.set)


class SnapshotProjection[T: BaseModel](Projection[T]):
    """A writer that can compare its entire inventory with a SnapshotSource.

    Args:
        model: Concrete Pydantic class for stored values.
        generation: Stable identity of this journal, renewed on replacement.
        head: Last committed projection sequence, zero for a new journal.
        capacity: Number of recent changes to retain in memory.

    Raises:
        TypeError: The row model is not a concrete Pydantic class.
        ValueError: Replay capacity is not a positive integer.
    """

    async def collect(self, scope: Scope, cursor: Cursor | None = None) -> Frame[T]:
        """Materialize a complete catch-up transfer before publishing any rows.

        Args:
            scope: Server-authorized reader grant.
            cursor: Last applied cursor. Omit for a complete snapshot.

        Returns:
            One delta or a replacement frame with no chunk metadata. The
            caller must have memory for the full visible set. Use catchup
            directly when staging large transfers on disk.

        Raises:
            ReplayError: Incomplete, inconsistent or unauthorized transfer.
        """
        frame = await self._collect(scope, cursor, bounded=False)
        assert frame is not None
        return frame

    def _snapshot_frames(self, scope: Scope, end: Cursor) -> AsyncGenerator[Frame[T]]:
        """SQL snapshots use the same pinned stream as an ordinary catch-up."""
        return self.catchup(scope)

    async def _collect(
        self, scope: Scope, cursor: Cursor | None, *, bounded: bool
    ) -> Frame[T] | None:
        """Validate the entire transfer before making a repair seed visible."""
        from ..recovery.bootstrap import seed_size

        size = 0
        self.ensure_active()
        end = Cursor(binding=self.binding(scope), seq=self.head)
        rows: list[Row[T]] = []
        transfer = None
        final = None
        index = 0
        position = cursor
        edits: dict[str, Row[T] | None] = {}
        pages = self._snapshot_frames(scope, end) if bounded else self.catchup(scope, cursor)
        async with aclosing(pages) as stream:
            async for frame in stream:
                through = frame.through
                if final is not None or through.binding != end.binding:
                    raise ReplayError("inconsistent catch-up cursor")
                if any(not row.topics & scope.topics for row in frame.upserts):
                    raise ReplayError("invisible catch-up row")
                if frame.start is not None:
                    # SQL pages advance independently, including invisible intervals.
                    if (
                        index
                        or position is None
                        or position.binding != end.binding
                        or frame.start != position.seq
                        or through.seq > end.seq
                        or (through.seq == frame.start and through != end)
                    ):
                        raise ReplayError("unexpected catch-up delta")
                    if through == end:
                        final = frame
                        if position == cursor:
                            continue  # A single complete delta needs no reconstruction.
                    edits.update((row.key, row) for row in frame.upserts)
                    edits.update(dict.fromkeys(frame.removes))
                    position = through
                    continue
                # Admission can wait for a SQL snapshot slot. Pin the first actual
                # snapshot, never a stale or future head, then require exact continuity.
                if not bounded and not index and end.seq <= through.seq <= self.head:
                    end = through
                if position != cursor or through != end:
                    raise ReplayError("unexpected catch-up snapshot")
                if bounded:
                    total = seed_size(frame, len(rows), size)
                    if total is None:
                        return None
                    size = total
                chunk = frame.chunk
                if chunk is None:
                    if index:
                        raise ReplayError("missing snapshot chunk")
                else:
                    if chunk.index != index or (index and transfer != chunk.snapshot):
                        raise ReplayError("discontinuous snapshot")
                    transfer = chunk.snapshot
                    rows.extend(frame.upserts)
                index += 1
                if frame.commit_cursor is not None:
                    final = frame
        self.ensure_active()
        if final is None or self.binding(scope) != end.binding:
            raise ReplayError("incomplete catch-up")
        if position != cursor:
            assert cursor is not None
            return self._frame(cursor.seq, end, edits)
        if final.chunk is None:
            return final
        try:
            return self.contracts.frame(start=None, through=end, upserts=tuple(rows))
        except ValueError as exc:
            raise ReplayError("invalid combined snapshot") from exc

    async def checkpoint(self, scope: Scope) -> Checkpoint | None:
        """Capture a consistent typed digest using the shared replica repair index.

        Args:
            scope: Trusted grant for the calling reader, never a client-supplied filter.

        Returns:
            A local checkpoint or None when the bounded repair index cannot be
            built (including unsupported numbers or an ongoing bootstrap).
            A cold call may stream the full authorized snapshot.

        Raises:
            ReplayError: A commit moved the snapshot during capture. Retry at
                the new head. A retired writer raises WriterUnavailable.
        """
        from ..recovery.bootstrap import build_index
        from ..recovery.checkpoint import Restored, lookup

        self.ensure_active()
        cursor = Cursor(binding=self.binding(scope), seq=self.head)
        mark = self.watermark
        index = await lookup(self, scope, typed=True)
        if index is None and not self._building_index:
            self._building_index = True
            try:
                snapshot = await self._collect(scope, None, bounded=True)
                if snapshot is not None:
                    index = await build_index(
                        self, scope, snapshot.through.seq, snapshot.upserts, typed=True
                    )
            finally:
                self._building_index = False
        self.ensure_active()
        if (
            self.head != cursor.seq
            or self.watermark != mark
            or self.binding(scope) != cursor.binding
        ):
            raise ReplayError("projection moved during checkpoint capture")
        if index is None:
            return None
        if isinstance(index, Restored):
            count = sum(branch.count for branch in index.manifest.branches.values())
        else:
            count = index.node.size if index.node else 0
        return Checkpoint(
            scope=scope, cursor=cursor, watermark=mark, row_count=count, root=index.root
        )

    @abstractmethod
    async def _inventory(self) -> dict[str, Row[T]]:
        """Writer-only reconciliation of bounded snapshots across all topics."""
        ...
