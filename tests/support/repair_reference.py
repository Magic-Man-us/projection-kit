"""Trusted, in-process repair evaluation. Never distribute signing keys to clients."""

from collections.abc import Awaitable, Callable
from contextlib import aclosing

from pydantic import BaseModel

from projection_kit import Projection, Row, Scope
from projection_kit.contracts.errors import ReplayError
from projection_kit.contracts.models import Cursor
from projection_kit.merkle.tree import root_digest, tree
from projection_kit.recovery.protocol import repair_digest
from projection_kit.replica.sqlite import Replica
from projection_kit.storage.sqlite import database_operation
from projection_kit.synchronization.receipts import channel_key, sign, valid
from tests.support.merkle_reference import differences


async def _snapshot[T: BaseModel](
    owner: Projection[T], scope: Scope
) -> tuple[Cursor, dict[str, Row[T]]]:
    """Use the existing frozen snapshot stream, including SQL writer isolation."""
    rows: dict[str, Row[T]] = {}
    through = None
    transfer = None
    complete = False
    pages = 0
    async with aclosing(owner.catchup(scope)) as frames:
        async for frame in frames:
            chunk = frame.chunk
            if (
                complete
                or frame.start is not None
                or frame.through.binding != owner.binding(scope)
                or (through and frame.through != through)
                or (chunk and chunk.index != pages)
                or (pages and (not chunk or chunk.snapshot != transfer))
            ):
                raise ReplayError("inconsistent repair snapshot")
            through = frame.through
            transfer = chunk.snapshot if chunk else None
            complete = not chunk or chunk.final
            pages += 1
            for row in frame.upserts:
                if row.key in rows or not scope.topics & row.topics:
                    raise ReplayError("invalid repair snapshot row")
                rows[row.key] = row
    if not through or not complete:
        raise ReplayError("incomplete repair snapshot")
    return through, rows


async def repair[T: BaseModel](
    owner: Projection[T],
    local: Replica[T],
    authorize: Callable[[], Awaitable[Scope | None]],
    name: str,
    signing_key: bytes,
    *,
    limit: int,
) -> int:
    """Return the number of keyed edits. Reject incompatible or oversized repairs."""
    if limit < 0 or len(signing_key) < 32 or owner.contracts.model is not local.model:
        raise ValueError("invalid repair configuration")
    scope = await authorize()
    previous = local.resume
    key = channel_key(signing_key, name)
    if not scope or not previous or not valid(key, previous, owner.binding(scope)):
        raise ReplayError("incompatible repair scope or receipt")
    through, rows = await _snapshot(owner, scope)
    if through.seq < previous.cursor.seq:
        raise ReplayError("stale repair snapshot")
    try:
        target = tree((k, bytes.fromhex(repair_digest(r, True))) for k, r in rows.items())
        with database_operation("inspect replica"):
            actual = tree((k, bytes.fromhex(d)) for k, d in local._leaves())
        changed: list[str] = []
        for record in differences(actual, target):
            if len(changed) == limit:
                raise ReplayError("repair exceeds edit budget")
            changed.append(record)
        expected = root_digest(target)
        del actual, target
    except ReplayError:
        raise
    except ValueError as exc:
        raise ReplayError("unsupported repair index") from exc
    if await authorize() != scope:
        raise ReplayError("repair authorization changed")
    owner.ensure_active()
    local._install_repair(
        previous,
        sign(key, through),
        (k for k in changed if k not in rows),
        (rows[k] for k in changed if k in rows),
        expected.hex(),
    )
    return len(changed)
