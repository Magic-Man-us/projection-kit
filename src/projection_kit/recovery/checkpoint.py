"""Durable scoped repair summaries. Only the journal owns record payloads."""

import asyncio
import json
import logging
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from hashlib import sha256
from typing import TYPE_CHECKING, Literal

from pydantic import BaseModel, Field

from ..contracts.errors import StorageError, WriterUnavailable
from ..contracts.models import Contract, Row, Scope
from ..merkle.tree import key_prefix
from ..observability.logs import record
from ..observability.signals import telemetry
from ..synchronization.visibility import visibility_key
from .index import Index
from .limits import (
    MAX_CACHE_BYTES,
    MAX_HISTORY,
    MAX_PREFIXES,
    MAX_ROWS,
    MAX_SOURCE_ROWS,
    MAX_STORAGE,
    Digest,
)
from .metadata import CheckpointStore, Clocks, Prefix, pack, unpack
from .protocol import branch_root

__all__: tuple[str, ...] = ()

if TYPE_CHECKING:
    from ..publication.live import Projection

_logger = logging.getLogger(__name__)


class Branch(Contract):
    digest: Digest
    size: int = Field(gt=0, le=MAX_STORAGE)
    count: int = Field(gt=0, le=MAX_SOURCE_ROWS)


class Manifest(Contract):
    seq: int = Field(ge=0)
    branches: dict[Prefix, Branch] = Field(max_length=MAX_PREFIXES)

    @property
    def size(self) -> int:
        return sum(b.size for b in self.branches.values())

    @property
    def root(self) -> str:
        return branch_root({p: b.digest for p, b in self.branches.items()})


def _summarize(index: Index) -> dict[str, Branch]:
    return {
        p: Branch(
            digest=digest,
            count=len(index.buckets[p]),
            size=index.sizes[p],
        )
        for p, digest in index.branches.items()
    }


def _key[T: BaseModel](owner: "Projection[T]", scope: Scope, typed: bool) -> str:
    parts = [
        owner.generation,
        typed,
        owner.contracts.model.model_json_schema(mode="serialization"),
        scope.tenant_id,
        scope.policy_version,
        sorted(scope.topics),
    ]
    return sha256(json.dumps(parts, sort_keys=True).encode()).hexdigest()


@contextmanager
def _optional_checkpoint[T: BaseModel](
    owner: "Projection[T]", phase: Literal["load", "save", "branch"]
) -> Iterator[None]:
    """Only derived metadata may fail independently of the authoritative journal."""
    try:
        yield
    except WriterUnavailable:
        raise
    except StorageError:
        owner.ensure_active()
        telemetry()._count("errors", operation="repair_checkpoint", reason=phase)
        record(
            _logger,
            logging.WARNING,
            "repair.checkpoint_failed",
            "Checkpoint unavailable during synchronization",
            error_origin=phase,
        )


async def _save[T: BaseModel](
    owner: "Projection[T]", db: CheckpointStore, key: str, manifest: Manifest
) -> bool:
    raw = manifest.model_dump_json()
    with _optional_checkpoint(owner, "save"):
        await db._save_view(key, manifest.seq, pack(key, raw))
        return True
    return False


async def checkpoint[T: BaseModel](owner: "Projection[T]", index: Index, seq: int) -> None:
    """Persist once per warm view and head. Retry failed saves on the next lookup."""
    db = owner._repair_db
    if db is None:
        return
    cache = owner._repairs
    key = (visibility_key(index.scope), index.typed)
    async with cache.save_lock:
        if seq != owner.head or key in cache.saved:
            return
        saved = await _save(
            owner,
            db,
            _key(owner, index.scope, index.typed),
            Manifest(seq=seq, branches=_summarize(index)),
        )
        # SQL can yield to publication or eviction. Never mark the next head saved.
        if saved and seq == owner.head and cache.get(index.scope, index.typed) is not None:
            cache.saved.add(key)


class BranchCache[T: BaseModel]:
    """Share bounded journal reads for one published head, before scope filtering."""

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self.clear()

    def clear(self) -> None:
        self._rows: dict[str, list[Row[T]]] = {}
        self._count = 0
        self._bytes = 0

    async def read(self, owner: "Projection[T]", seq: int, prefix: str, left: int) -> list[Row[T]]:
        """Read one source bucket at a stable head, counting even hidden rows.

        Cache entries precede scope filtering. Callers must filter for each grant
        and charge cached rows against the same budget as a database read."""
        async with self._lock:
            db = owner._repair_db
            if db is None or seq != owner.head:
                raise ValueError("stale repair view")
            cached = self._rows.get(prefix)
            if cached is not None:
                if len(cached) > left:
                    raise ValueError("branch work budget")
                return cached
            data = None
            with _optional_checkpoint(owner, "branch"):
                data = await db._branch_rows(prefix, left + 1)
            if data is None:
                raise ValueError("repair branch unavailable")
            if len(data) > left or owner.head != seq:
                raise ValueError("branch work budget or head changed")
            rows = [owner.contracts.row.model_validate_json(raw) for raw in data]
            if any(key_prefix(row.key) != prefix for row in rows):
                raise ValueError("misplaced record")
            size = sum(len(raw.encode()) for raw in data)
            if self._count + len(rows) <= MAX_SOURCE_ROWS and self._bytes + size <= MAX_CACHE_BYTES:
                self._rows[prefix] = rows
                self._count += len(rows)
                self._bytes += size
            return rows


async def _read[T: BaseModel](
    owner: "Projection[T]", scope: Scope, seq: int, prefixes: Iterable[str], typed: bool
) -> Index:
    if owner.head != seq:
        raise ValueError("stale repair view")
    left = MAX_SOURCE_ROWS
    rows: list[Row[T]] = []
    for prefix in prefixes:
        data = await owner._branches.read(owner, seq, prefix, left)
        left -= len(data)
        rows.extend(row for row in data if row.topics & scope.topics)
    return Index.build(scope, rows, typed)


class Restored[T: BaseModel]:
    def __init__(self, owner: "Projection[T]", scope: Scope, manifest: Manifest, typed: bool):
        self.typed = typed
        self.owner = owner
        self.scope = scope
        self.manifest = manifest
        self.root = manifest.root
        self.size = manifest.size
        self.branches = {p: b.digest for p, b in manifest.branches.items()}

    async def select(self, prefixes: tuple[str, ...]) -> Index | None:
        """Reconstruct requested buckets at the offered sequence.

        Undo later edits with the first before-image per key. Never return rows
        unless their counts, byte sizes and digests match the offered manifest."""
        wanted = set(prefixes)
        expected = {p: b for p, b in self.manifest.branches.items() if p in wanted}
        # Hidden source rows may increase cost, never decrease the visible lower bound.
        if sum(b.count for b in expected.values()) > MAX_SOURCE_ROWS:
            telemetry()._count("repair_work", kind="skipped_source_read")
            return None
        try:
            head = self.owner.head
            if head - self.manifest.seq > MAX_HISTORY:
                return None
            selected = await _read(self.owner, self.scope, head, wanted, self.typed)
            if _summarize(selected) == expected:
                return selected
            _, changes = await self.owner._history(self.manifest.seq, head)
            if not changes:
                return None
            # Restore the first before-image per key at the offered head. Later edits replay.
            undo: dict[str, Row[T] | None] = {}
            for change in changes:
                if change.key not in undo and key_prefix(change.key) in wanted:
                    row = change.before
                    undo[change.key] = row if row and row.topics & self.scope.topics else None
            if undo:
                selected = selected._apply(undo.items())
        except ValueError:
            return None
        return selected if _summarize(selected) == expected else None


async def restore[T: BaseModel](
    owner: "Projection[T]", scope: Scope, typed: bool = False
) -> Restored[T] | None:
    """Reuse a scoped manifest only while the journal stays at the captured head.

    Refresh every prefix changed since the saved sequence, dropping buckets
    that became empty. Return None on invalid metadata or exhausted budgets
    so delivery can choose another recovery path."""
    db = owner._repair_db
    if db is None:
        return None
    seq = owner.head
    key = _key(owner, scope, typed)
    stored = None
    with _optional_checkpoint(owner, "load"):
        stored = await db._load_view(key)
    if stored is None or owner.head != seq:
        return None
    encoded, raw = stored
    try:
        saved = Manifest.model_validate_json(unpack(key, encoded))
        clocks = Clocks.model_validate_json(unpack("clocks", raw))
        if clocks.head != seq or saved.seq > seq:
            return None
        dirty = {p for p, n in clocks.changed.items() if n > saved.seq}
        if dirty:
            fresh = await _read(owner, scope, seq, dirty, typed)
            branches = {p: b for p, b in saved.branches.items() if p not in dirty}
            branches.update(_summarize(fresh))
            saved = Manifest(seq=seq, branches=branches)
            if saved.size > MAX_STORAGE or sum(b.count for b in branches.values()) > MAX_ROWS:
                return None
            await _save(owner, db, key, saved)
        return Restored(owner, scope, saved, typed) if owner.head == seq else None
    except ValueError:
        return None


async def lookup[T: BaseModel](
    owner: "Projection[T]", scope: Scope, typed: bool
) -> Index | Restored[T] | None:
    warm = owner._repairs.get(scope, typed)
    if warm is None:
        return await restore(owner, scope, typed)
    # A SQL checkpoint may yield to a commit. Always pair the latest view with the head.
    await checkpoint(owner, warm, owner.head)
    await owner._validate_read()
    return owner._repairs.get(scope, typed)
