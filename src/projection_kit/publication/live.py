"""Publish committed changes and route live readers on the writer event loop."""

import asyncio
import json
import logging
from abc import ABC, abstractmethod
from collections import defaultdict
from collections.abc import AsyncGenerator, Callable, Iterable, Iterator
from contextlib import aclosing, contextmanager
from dataclasses import dataclass
from functools import cached_property
from time import perf_counter
from typing import Literal, Protocol

from pydantic import BaseModel

from ..configuration import defaults
from ..configuration.timing import DEFAULT_STREAM
from ..contracts.errors import ReplayError, WriterUnavailable
from ..contracts.identity import identity_hash
from ..contracts.models import (
    Change,
    Chunk,
    Contracts,
    Cursor,
    Frame,
    Observation,
    Row,
    Scope,
    copy_data,
)
from ..observability.logs import record
from ..observability.signals import Operation, telemetry
from ..synchronization.visibility import Visibility, coalesce, visibility_key

__all__: tuple[str, ...] = ()

logger = logging.getLogger(__name__)


class _Ring[T: BaseModel]:
    """Keep the engine's last capacity changes, checking absolute sequence tags on wrap."""

    def __init__(self, capacity: int, head: int = 0):
        defaults.positive_int("capacity", capacity)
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
class LivePlan[T: BaseModel]:
    """Share coalesced rows only while both the interval and routed positions match."""

    start: int
    positions: tuple[int, ...]
    rows: dict[str, Row[T] | None]


class _Positioned(Protocol):
    """The live handoff needs only a cursor, even for a deferred first page."""

    @property
    def through(self) -> Cursor: ...


@dataclass(frozen=True, repr=False)
class SnapshotPage[T: BaseModel]:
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


class Reader:
    """Track one subscription. Overflow discards hints so the reader will replay."""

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
        from ..recovery.checkpoint import BranchCache
        from ..recovery.index import IndexCache
        from ..recovery.metadata import CheckpointStore

        self._repair_db: CheckpointStore | None = None

        self._branches = BranchCache[T]()
        self._repairs = IndexCache()
        self._building_index = False
        self._retired = False
        self.generation = generation
        self._ring: _Ring[T] = _Ring(capacity, head)
        self._index: dict[str, set[Reader]] = defaultdict(set)
        self._watchers: dict[Visibility, set[Reader]] = defaultdict(set)
        self._plans: dict[Visibility, LivePlan[T]] = {}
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

    @contextmanager
    def _index_build(self) -> Iterator[bool]:
        """Admit one cold build per writer, including across suspended streams."""
        if self._building_index:
            yield False
            return
        self._building_index = True
        try:
            yield True
        finally:
            self._building_index = False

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
        with telemetry()._operation(Operation.PUBLISH):
            if changes:
                self._plans.clear()
                self._branches.clear()
                self._repairs.advance(changes)
            routed = 0
            for change in changes:
                self._ring.append(change)
                readers: set[Reader] = set()
                for row in (change.before, change.after):
                    if row:
                        for topic in row.topics:
                            readers.update(self._index.get(topic, ()))
                routed += len(readers)
                entry = (change.seq, started_ns)
                for reader in readers:
                    if reader.pending is not None:
                        telemetry()._queued(len(reader.pending) + 1, change.seq - reader.sequence)
                        if len(reader.pending) >= self._ring.capacity:
                            record(
                                logger,
                                logging.DEBUG,
                                "subscriber.overflow",
                                "Slow subscriber will replay from its cursor",
                            )
                            reader.pending = None
                            telemetry()._count("overflows")
                        else:
                            reader.pending.append(entry)
                    reader.ready.set()
            if changes:
                telemetry()._count("changes", len(changes))
                telemetry()._count("routed", routed)
                telemetry()._utilization((self.head - self._ring.floor) / self._ring.capacity)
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
                row.model_copy(update={"value": copy_data(row.value)})
                for row in final.values()
                if row
            ),
            removes=tuple(key for key, row in final.items() if row is None),
        )

        telemetry()._seconds(
            "frame", perf_counter() - started, kind="delta" if final else "progress"
        )
        return frame

    def _snapshot_frame(
        self, end: Cursor, rows: Iterable[Row[T]], chunk: Chunk | None = None
    ) -> Frame[T]:
        started = perf_counter()
        frame = self.contracts.frame(start=None, through=end, upserts=tuple(rows), chunk=chunk)
        telemetry()._seconds("frame", perf_counter() - started, kind="snapshot")
        return frame

    def _snapshot_pages(self, scope: Scope) -> AsyncGenerator[SnapshotPage[T]] | None:
        """Only backends with immutable scoped spools can defer decoding."""
        return None

    def _live_plan(self, scope: Scope, frame: Frame[T]) -> LivePlan[T] | None:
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
        reader: Reader,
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
            self._plans[visibility] = LivePlan(cursor.seq, positions, final)
        return self._frame(cursor.seq, end, final)

    def watch(
        self,
        scope: Scope,
        cursor: Cursor | None = None,
        heartbeat: float = DEFAULT_STREAM.heartbeat,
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
        return self._watch(scope, cursor, heartbeat, Reader())

    async def _watch[P: _Positioned](
        self,
        scope: Scope,
        cursor: Cursor | None,
        heartbeat: float,
        reader: Reader,
        initial: AsyncGenerator[P] | None = None,
    ) -> AsyncGenerator[Frame[T] | P]:
        """Register before catch-up so concurrent commits cannot fall into a gap.

        Treat notifications as hints. Resume from the last yielded position when
        history is needed and unregister the reader even on cancellation."""
        if not defaults.valid_duration(heartbeat):
            raise ValueError("positive heartbeat required")
        visibility = visibility_key(scope)
        reader.sequence = cursor.seq if cursor else self.head
        signals = telemetry()
        started = perf_counter()
        signals._subscribers(1)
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
            signals._subscribers(-1)
            signals._seconds("lifetime", perf_counter() - started)
            for topic in scope.topics:
                self._index[topic].remove(reader)
                if not self._index[topic]:
                    del self._index[topic]
