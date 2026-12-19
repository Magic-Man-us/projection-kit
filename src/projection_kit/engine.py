"""One event-loop owner. No suspension between commit, publication and routing."""

import asyncio
import json
import logging
from abc import ABC, abstractmethod
from collections import defaultdict
from collections.abc import AsyncGenerator, Callable, Iterable
from contextlib import aclosing
from dataclasses import dataclass
from functools import cached_property
from itertools import batched
from tempfile import TemporaryFile
from threading import Event
from time import perf_counter, time_ns
from typing import Literal, Protocol
from uuid import uuid4

from pydantic import BaseModel

from . import _defaults
from ._recovery import Digest
from ._sync import Visibility, coalesce, run_owned, visibility_key
from ._sync.identity import identity_hash
from .errors import ReplayError, WriterUnavailable
from .models import (
    Change,
    Chunk,
    Contract,
    Contracts,
    Cursor,
    Frame,
    Observation,
    Position,
    Row,
    Scope,
    _copy_data,
)
from .observability.logs import record
from .observability.signals import Operation, telemetry
from .storage import Storage
from .timing import _DEFAULT_STREAM

__all__ = ["Checkpoint", "Engine", "Projection", "SnapshotProjection"]

logger = logging.getLogger(__name__)


class _Ring[T: BaseModel]:
    """Keep the engine's last capacity changes, checking absolute sequence tags on wrap."""

    def __init__(self, capacity: int, head: int = 0):
        _defaults.positive_int("capacity", capacity)
        self._slots: list[Change[T] | None] = [None] * capacity
        self.head = head
        self.floor = head

    @property
    def capacity(self) -> int:
        return len(self._slots)

    def append(self, change: Change[T]) -> None:
        if change.seq != self.head + 1:
            raise ReplayError("noncontiguous journal")
        self.head = change.seq
        self._slots[self.head % len(self._slots)] = change
        self.floor = max(self.floor, self.head - len(self._slots))

    def get(self, seq: int) -> Change[T] | None:
        item = self._slots[seq % len(self._slots)]
        return item if item and item.seq == seq else None

    def read(self, start: int, end: int) -> list[Change[T]] | None:
        if not self.floor <= start <= end <= self.head:
            return None
        result = []
        for seq in range(start + 1, end + 1):
            item = self.get(seq)
            if item is None:
                return None
            result.append(item)
        return result


@dataclass(frozen=True, slots=True, weakref_slot=True, eq=False)
class _Plan[T: BaseModel]:
    start: int
    positions: tuple[int, ...]
    rows: dict[str, Row[T] | None]


class _Positioned(Protocol):
    """The live handoff needs only a cursor, even for a deferred first page."""

    @property
    def through(self) -> Cursor: ...


@dataclass(frozen=True, repr=False)
class _SnapshotPage[T: BaseModel]:
    """An immutable spool page with a reader-local, on-demand typed view.

    Each reader owns its decoder. Only a repair seed or a cache miss needs
    rows. The spool invokes each registered eviction callback on final close.
    """

    through: Cursor
    chunk: Chunk
    decode: Callable[[], Frame[T]]
    on_close: set[Callable[[str], None]]

    @cached_property
    def frame(self) -> Frame[T]:
        """Decode at most once even when priming also needs this reader's rows."""
        return self.decode()

    @property
    def commit_cursor(self) -> Cursor | None:
        return self.through if self.chunk.final else None


class _Reader:
    def __init__(self) -> None:
        self.ready = asyncio.Event()
        self.pending: list[tuple[int, int]] | None = []
        self.sequence = 0
        self.commit_started_ns: int | None = None


class Projection[T: BaseModel](ABC):
    """Publish observations and stream authorized views from one writer.

    Use open_projection to obtain a writer. These parameters initialize a
    custom storage implementation.

    Args:
        model: Concrete Pydantic class for stored values.
        generation: Stable identity of this journal, renewed on replacement.
        head: Last committed projection sequence, zero for a new journal.
        capacity: Number of recent changes to retain in memory.

    Raises:
        TypeError: The row model is not a concrete Pydantic class.
        ValueError: Replay capacity is not a positive integer.
    """

    def __init__(self, model: type[T], generation: str, head: int, capacity: int):
        # Model and wire consumers never construct a publisher.
        from ._recovery.checkpoint import BranchCache
        from ._recovery.index import IndexCache
        from ._recovery.metadata import CheckpointStore

        self._repair_db: CheckpointStore | None = None

        self._branches = BranchCache[T]()
        self._repairs = IndexCache()
        self._building_index = False
        self._retired = False
        self.generation = generation
        self._ring: _Ring[T] = _Ring(capacity, head)
        self._index: dict[str, set[_Reader]] = defaultdict(set)
        self._watchers: dict[Visibility, set[_Reader]] = defaultdict(set)
        self._plans: dict[Visibility, _Plan[T]] = {}
        self.contracts = Contracts(model)

    @property
    def head(self) -> int:
        """Latest published sequence in this generation, independent of source progress."""
        return self._ring.head

    @property
    @abstractmethod
    def watermark(self) -> int:
        """Return the persisted source checkpoint used to resume ingestion."""
        ...

    @abstractmethod
    async def commit(self, batch: Iterable[Observation[T]], mark: int | None = None) -> int:
        """Persist a batch before notifying readers.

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
        ...

    @abstractmethod
    def catchup(self, scope: Scope, cursor: Cursor | None = None) -> AsyncGenerator[Frame[T]]:
        """Replay to the current head, falling back to a scoped snapshot.

        Args:
            scope: Server-authorized reader and topic grants.
            cursor: Last locally committed position. Omit for a complete snapshot.

        Yields:
            One or more ordered delta frames or a complete replacement snapshot.
        """
        ...

    def ensure_active(self) -> None:
        """Check that this writer can still serve requests.

        Raises:
            WriterUnavailable: Publication failed or this writer retired. Reopen the projection.
        """
        if self._retired:
            raise WriterUnavailable("writer retired, reopen the projection")

    async def _validate_read(self) -> None:
        """Validate ownership before serving data without a storage read."""
        self.ensure_active()

    def _retire(self) -> None:
        """Wake each watch once, including readers without topic grants."""
        self._retired = True
        for readers in self._watchers.values():
            for reader in readers:
                reader.ready.set()

    def _publish_committed(self, changes: list[Change[T]], started_ns: int) -> int:
        try:
            return self._publish(changes, started_ns)
        except BaseException:
            self._retire()
            raise

    def _publish(self, changes: list[Change[T]], started_ns: int) -> int:
        """Route committed changes without yielding between cache invalidation and notification.

        Use both topic sets so readers who lost access receive removals. On queue
        overflow discard hints and recover from the reader's last cursor."""
        with telemetry().operation(Operation.PUBLISH):
            if changes:
                self._plans.clear()
                self._branches.clear()
                self._repairs.advance(changes)
            routed = 0
            for change in changes:
                self._ring.append(change)
                readers: set[_Reader] = set()
                for row in (change.before, change.after):
                    if row:
                        for topic in row.topics:
                            readers.update(self._index.get(topic, ()))
                routed += len(readers)
                entry = (change.seq, started_ns)
                for reader in readers:
                    if reader.pending is not None:
                        telemetry().queued(len(reader.pending) + 1, change.seq - reader.sequence)
                        if len(reader.pending) >= self._ring.capacity:
                            record(
                                logger,
                                logging.DEBUG,
                                "subscriber.overflow",
                                "Slow subscriber will replay from its cursor",
                            )
                            reader.pending = None
                            telemetry().count("overflows")
                        else:
                            reader.pending.append(entry)
                    reader.ready.set()
            if changes:
                telemetry().count("changes", len(changes))
                telemetry().count("routed", routed)
                telemetry().utilization((self.head - self._ring.floor) / self._ring.capacity)
                record(
                    logger,
                    logging.DEBUG,
                    "batch.published",
                    "Published projection batch",
                    change_count=len(changes),
                    head=self.head,
                )
            return len(changes)

    async def _journal_range(self, start: int, end: int) -> list[Change[T]] | None:
        """Return a complete (start, end] interval or decline durable replay."""
        return None

    async def _history(
        self, start: int, end: int
    ) -> tuple[Literal["ring", "journal"], list[Change[T]] | None]:
        """Use the same complete interval for async replay and repair rollback."""
        changes = self._ring.read(start, end)
        if changes is not None:
            return "ring", changes
        return "journal", await self._journal_range(start, end)

    def _expired(self, seq: int) -> bool:
        return False

    def binding(self, scope: Scope) -> str:
        """Bind resume positions to this journal and reader.

        Args:
            scope: Authorized identity, policy and grants to bind together.

        Returns:
            An opaque identifier for this generation and scope. A changed binding requires a
            fresh authorized snapshot.
        """
        key = [self.generation, scope.reader, scope.policy_version, sorted(scope.topics)]
        if scope.tenant_id is not None:
            key.append(scope.tenant_id)
        return identity_hash(json.dumps(key))

    def _delta(
        self, scope: Scope, start: int, end: Cursor, changes: Iterable[Change[T]]
    ) -> Frame[T]:
        return self._frame(start, end, coalesce(scope, changes))

    def _frame(self, start: int, end: Cursor, final: dict[str, Row[T] | None]) -> Frame[T]:
        started = perf_counter()
        frame = self.contracts.frame(
            start=start,
            through=end,
            # Keys and topic sets are immutable. Nested consumer data can still mutate.
            upserts=tuple(
                row.model_copy(update={"value": _copy_data(row.value)})
                for row in final.values()
                if row
            ),
            removes=tuple(key for key, row in final.items() if row is None),
        )

        telemetry().seconds(
            "frame", perf_counter() - started, kind="delta" if final else "progress"
        )
        return frame

    def _snapshot_frame(
        self, end: Cursor, rows: Iterable[Row[T]], chunk: Chunk | None = None
    ) -> Frame[T]:
        started = perf_counter()
        frame = self.contracts.frame(start=None, through=end, upserts=tuple(rows), chunk=chunk)
        telemetry().seconds("frame", perf_counter() - started, kind="snapshot")
        return frame

    def _snapshot_pages(self, scope: Scope) -> AsyncGenerator[_SnapshotPage[T]] | None:
        """Only backends with immutable scoped spools can defer decoding."""
        return None

    def _live_plan(self, scope: Scope, frame: Frame[T]) -> _Plan[T] | None:
        """Only the current live interval can reuse a channel's encoded rows."""
        if frame.start is None or frame.through.seq != self.head:
            return None
        plan = self._plans.get(visibility_key(scope))
        if plan is None or plan.start != frame.start:
            return None
        return plan

    def _live(
        self,
        scope: Scope,
        visibility: Visibility,
        cursor: Cursor,
        reader: _Reader,
        pending: list[tuple[int, int]],
    ) -> Frame[T] | None:
        end = Cursor(binding=cursor.binding, seq=self.head)
        positions = tuple(seq for seq, _ in pending if seq > cursor.seq)
        if not positions:
            reader.commit_started_ns = None
            return self._frame(cursor.seq, end, {})

        # Ordered routing means catch-up can only have consumed a prefix.
        skipped = len(pending) - len(positions)
        reader.commit_started_ns = pending[skipped][1]
        # One plan per visibility at this head. A lagging reader must match
        # both the interval and the routed positions or do its own work.
        plan = self._plans.get(visibility)
        if plan is not None and plan.start == cursor.seq and plan.positions == positions:
            return self._frame(cursor.seq, end, plan.rows)

        items: list[Change[T]] = []
        for position in positions:
            change = self._ring.get(position)
            if change is None:
                return None
            items.append(change)
        final = coalesce(scope, items)
        if len(self._watchers[visibility]) > 1:
            self._plans[visibility] = _Plan(cursor.seq, positions, final)
        return self._frame(cursor.seq, end, final)

    def watch(
        self,
        scope: Scope,
        cursor: Cursor | None = None,
        heartbeat: float = _DEFAULT_STREAM.heartbeat,
    ) -> AsyncGenerator[Frame[T]]:
        """Catch up, then follow live changes until the iterator is closed.

        Close and reopen the stream when grants change.

        Args:
            scope: Server-authorized reader and topic grants.
            cursor: Last locally committed position. Omit for a complete snapshot.
            heartbeat: Positive idle wait in seconds before checking progress again.

        Returns:
            An async iterator of scoped frames. Persist progress even for empty deltas.

        Raises:
            ValueError: The heartbeat is nonpositive or nonfinite when iteration starts.
            WriterUnavailable: The writer lost ownership. Reconnect to the new owner.
        """
        return self._watch(scope, cursor, heartbeat, _Reader())

    async def _watch[P: _Positioned](
        self,
        scope: Scope,
        cursor: Cursor | None,
        heartbeat: float,
        reader: _Reader,
        initial: AsyncGenerator[P] | None = None,
    ) -> AsyncGenerator[Frame[T] | P]:
        """Register before catch-up so concurrent commits cannot fall into a gap.

        Treat notifications as hints. Resume from the last yielded position when
        history is needed and unregister the reader even on cancellation."""
        if not _defaults.valid_duration(heartbeat):
            raise ValueError("positive heartbeat required")
        visibility = visibility_key(scope)
        reader.sequence = cursor.seq if cursor else self.head
        signals = telemetry()
        started = perf_counter()
        signals.subscribers(1)
        watchers = self._watchers[visibility]
        watchers.add(reader)
        for topic in scope.topics:
            self._index[topic].add(reader)
        try:
            recover = True
            while True:
                if recover:
                    reader.commit_started_ns = None
                    # Register the reader before advancing even a deferred bootstrap.
                    source = initial if initial is not None else self.catchup(scope, cursor)
                    initial = None
                    async with aclosing(source) as frames:
                        async for frame in frames:
                            cursor = frame.through
                            reader.sequence = cursor.seq
                            yield frame
                            # Release the last page before waiting for another publication.
                            del frame
                assert cursor is not None
                try:
                    async with asyncio.timeout(heartbeat):
                        await reader.ready.wait()
                except TimeoutError:
                    await self._validate_read()
                self.ensure_active()
                reader.ready.clear()
                pending, reader.pending = reader.pending, []
                if pending is not None:
                    delta = self._live(scope, visibility, cursor, reader, pending)
                    if delta is not None:
                        cursor = delta.through
                        reader.sequence = cursor.seq
                        recover = False
                        yield delta
                        del delta
                        continue
                recover = True
        finally:
            watchers.remove(reader)
            if len(watchers) == 1:
                self._plans.pop(visibility, None)
            elif not watchers:
                del self._watchers[visibility]
            signals.subscribers(-1)
            signals.seconds("lifetime", perf_counter() - started)
            for topic in scope.topics:
                self._index[topic].remove(reader)
                if not self._index[topic]:
                    del self._index[topic]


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
        from ._recovery.index import Index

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
        from ._recovery.bootstrap import seed_size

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
        from ._recovery.bootstrap import build_index
        from ._recovery.checkpoint import Restored, lookup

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
        capacity: int = _defaults.CAPACITY,
        *,
        chunk_size: int = _defaults.CHUNK_SIZE,
    ):
        from ._recovery.metadata import CheckpointStore

        _defaults.positive_int("chunk_size", chunk_size)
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
        with telemetry().operation(Operation.COMMIT):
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
        with telemetry().operation(Operation.REPLAY):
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
                    telemetry().count("replay", source=source)
                    return self._delta(scope, cursor.seq, end, changes)
            telemetry().count("replay", source="snapshot" if cursor else "initial")
            if cursor is not None:
                record(
                    logger,
                    logging.INFO,
                    "replay.snapshot",
                    "Replacing unavailable or incompatible projection",
                    head=end.seq,
                )
            return None
