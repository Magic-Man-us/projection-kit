"""Seed an optional scoped index from the committed snapshot stream."""

from collections.abc import AsyncGenerator, Iterable
from contextlib import aclosing
from typing import overload

from pydantic import BaseModel

from ..contracts.models import Frame, Row, Scope
from ..publication.live import Projection, SnapshotPage
from ..synchronization.tasks import run_owned
from .checkpoint import checkpoint
from .index import Index
from .limits import MAX_HISTORY, MAX_ROWS, MAX_STORAGE


def seed_size[T: BaseModel](frame: Frame[T], count: int, size: int) -> int | None:
    """Charge one snapshot page to the repair seed, stopping before excess encoding."""
    if frame.start is not None or count + len(frame.upserts) > MAX_ROWS:
        return None
    total = size + len(frame.model_dump_json(round_trip=True).encode())
    return total if total <= MAX_STORAGE else None


async def build_index[T: BaseModel](
    owner: Projection[T], scope: Scope, seq: int, rows: Iterable[Row[T]], typed: bool = False
) -> Index | None:
    """Return the frozen view, installing a current copy only if the ring bridges the build."""

    def build() -> Index | None:
        try:
            return Index.build(scope, rows, typed)
        except ValueError:
            return None

    # A rejected seed must not swallow cancellation while we join its worker.
    frozen = await run_owned(build)
    if frozen is None:
        return None
    if 0 <= owner.head - seq <= MAX_HISTORY:
        changes = owner._ring.read(seq, owner.head)
        if changes is not None:
            try:
                current = frozen.advance(changes) if changes else frozen
                owner._repairs.install(current)
                await checkpoint(owner, current, owner.head)
            except ValueError:
                pass
    return frozen


@overload
def prime[T: BaseModel](
    owner: Projection[T], scope: Scope, stream: AsyncGenerator[Frame[T]], typed: bool = False
) -> AsyncGenerator[Frame[T]]: ...


@overload
def prime[T: BaseModel](
    owner: Projection[T],
    scope: Scope,
    stream: AsyncGenerator[Frame[T] | SnapshotPage[T]],
    typed: bool = False,
) -> AsyncGenerator[Frame[T] | SnapshotPage[T]]: ...


async def prime[T: BaseModel](
    owner: Projection[T],
    scope: Scope,
    stream: AsyncGenerator[Frame[T] | SnapshotPage[T]],
    typed: bool = False,
) -> AsyncGenerator[Frame[T] | SnapshotPage[T]]:
    """Collect at most one bootstrap per owner, releasing the seed before live delivery."""
    async with aclosing(stream):
        if not owner._building_index and owner._repairs.get(scope, typed) is None:
            owner._building_index = True
            rows: list[Row[T]] = []
            size = 0
            try:
                async for item in stream:
                    frame = item.frame if isinstance(item, SnapshotPage) else item
                    total = seed_size(frame, len(rows), size)
                    if total is not None:
                        size = total
                        rows.extend(frame.upserts)
                    complete = frame.commit_cursor is not None
                    if total is not None and complete:
                        await build_index(owner, scope, frame.through.seq, rows, typed)
                    if complete or total is None:
                        break
                    yield item
                    del item, frame
                else:
                    return
            finally:
                owner._building_index = False
                del rows
            del frame
            yield item
            del item
        async for item in stream:
            yield item
            del item
