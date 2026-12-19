"""Bounded copy-on-write repair views per projection owner."""

import asyncio
from collections import OrderedDict
from collections.abc import Iterable
from dataclasses import dataclass, replace
from operator import itemgetter

from pydantic import BaseModel

from ..contracts.models import Change, Row, Scope
from ..merkle.tree import (
    Edit,
    Node,
    Work,
    key_path,
    key_prefix,
    prefix_for,
    root_digest,
    update_tree,
)
from ..synchronization.visibility import Visibility, coalesce, visibility_key
from .limits import MAX_HISTORY, MAX_KEY_LENGTH, MAX_ROWS, MAX_SOURCE_ROWS, MAX_STORAGE
from .protocol import Tree, branch_hashes, repair_digest

type Bucket = dict[str, tuple[str, bytes]]


@dataclass(frozen=True, slots=True)
class Index:
    """A frozen authorized view. Published buckets may be shared by other readers."""

    scope: Scope
    buckets: dict[str, Bucket]
    node: Node | None
    size: int
    typed: bool
    sizes: dict[str, int]

    @property
    def root(self) -> str:
        return root_digest(self.node).hex()

    @property
    def branches(self) -> dict[str, str]:
        return branch_hashes(self.node)

    @classmethod
    def build[T: BaseModel](
        cls, scope: Scope, rows: Iterable[Row[T]], typed: bool = False
    ) -> "Index":
        return cls(scope, {}, None, 0, typed, {})._apply((r.key, r) for r in rows)

    def advance[T: BaseModel](self, changes: list[Change[T]]) -> "Index":
        """Coalesce visible changes, including removals when a row leaves the scope."""
        if len(changes) > MAX_HISTORY:
            raise ValueError("bulk change")
        return self._apply(coalesce(self.scope, changes).items())

    def _apply[T: BaseModel](self, rows: Iterable[tuple[str, Row[T] | None]]) -> "Index":
        """Apply coalesced rows or removals to a private copy of each touched bucket.

        Each key occurs once. Reuse the original view when all entries match.
        Keep the serialized byte counts consistent with payloads, even for
        changes that preserve the portable digest. ValueError leaves the frozen
        view usable if a row exceeds the repair limits.
        """
        buckets = self.buckets
        sizes = self.sizes
        size = self.size
        edits: list[Edit] = []
        for key, row in rows:
            path = key_path(key)
            prefix = prefix_for(path)
            bucket = buckets.get(prefix)
            old = bucket.get(key) if bucket else None
            entry = None
            if row is not None:
                if len(key) > MAX_KEY_LENGTH or not row.topics & self.scope.topics:
                    raise ValueError("unsupported row")
                entry = (
                    repair_digest(row, self.typed),
                    row.model_dump_json(round_trip=True).encode(),
                )
            if old == entry:
                continue
            # Copy each level only on its first actual change in this batch.
            if buckets is self.buckets:
                buckets = buckets.copy()
                sizes = sizes.copy()
            if bucket is None or bucket is self.buckets.get(prefix):
                bucket = bucket.copy() if bucket else {}
                buckets[prefix] = bucket
            delta = (len(entry[1]) if entry else 0) - (len(old[1]) if old else 0)
            size += delta
            sizes[prefix] = sizes.get(prefix, 0) + delta
            if entry is None:
                del bucket[key]
            else:
                bucket[key] = entry
            if size > MAX_STORAGE or len(bucket) > MAX_SOURCE_ROWS or len(edits) >= MAX_ROWS:
                raise ValueError("repair index budget")
            edits.append((path, key, bytes.fromhex(entry[0]) if entry else None))
        if not edits:
            return self
        edits.sort(key=itemgetter(0))
        node = update_tree(self.node, edits, 0, len(edits), Work())
        if node and node.size > MAX_ROWS:
            raise ValueError("repair row budget")
        return Index(self.scope, buckets, node, size, self.typed, sizes)

    def select(self, prefixes: tuple[str, ...]) -> Tree | None:
        """Return proofs for requested buckets, or None if they exceed the source budget."""
        leaves: dict[str, tuple[str, str]] = {}
        for prefix in set(prefixes):
            bucket = self.buckets.get(prefix, {})
            if len(leaves) + len(bucket) > MAX_SOURCE_ROWS:
                return None
            for key, (digest, _) in bucket.items():
                leaves[key] = (prefix, digest)
        return Tree(self.root, self.branches, leaves)

    def payload(self, key: str) -> bytes:
        return self.buckets[key_prefix(key)][key][1]


class IndexCache:
    """Share by visibility and bound both commit fan-out and retained payload bytes."""

    def __init__(self) -> None:
        self.save_lock = asyncio.Lock()
        self.saved: set[tuple[Visibility, bool]] = set()
        self._shared: dict[str, int] = {}
        self._views: OrderedDict[tuple[Visibility, bool], Index] = OrderedDict()

    def get(self, scope: Scope, typed: bool = False) -> Index | None:
        key = (visibility_key(scope), typed)
        view = self._views.get(key)
        if view is not None:
            self._views.move_to_end(key)
        return view

    def install(self, view: Index) -> None:
        key = (visibility_key(view.scope), view.typed)
        self._views[key] = view
        self._views.move_to_end(key)
        if len(self._views) > 2:
            self._views.popitem(last=False)
        self._shared.clear()
        self._share(view.buckets)
        self.saved.intersection_update(self._views)

    def advance[T: BaseModel](self, changes: list[Change[T]]) -> None:
        """Advance each shared view once. Discard invalid views after the durable commit."""
        # The manifest includes the journal sequence, even for invisible changes.
        self.saved.clear()
        touched: set[str] = set()
        for key, view in tuple(self._views.items()):
            try:
                updated = view.advance(changes)
                self._views[key] = updated
                if len(self._views) == 2 and updated is not view:
                    touched.update(
                        p
                        for p, bucket in updated.buckets.items()
                        if view.buckets.get(p) is not bucket
                    )
            except Exception:
                # Optional derived state cannot invalidate a durable commit.
                del self._views[key]
        if touched or len(self._views) < 2:
            self._share(touched)

    def _share(self, prefixes: Iterable[str]) -> None:
        """Only identical buckets can share storage. Never mutate a frozen exchange."""
        if len(self._views) < 2:
            self._shared.clear()
            return
        first, second = self._views.values()
        buckets = second.buckets
        for prefix in prefixes:
            self._shared.pop(prefix, None)
            bucket = first.buckets.get(prefix)
            if bucket and bucket == buckets.get(prefix):
                if buckets is second.buckets:
                    buckets = buckets.copy()
                buckets[prefix] = bucket
                self._shared[prefix] = first.sizes[prefix]
        if buckets is not second.buckets:
            self._views[visibility_key(second.scope), second.typed] = replace(
                second, buckets=buckets
            )
        if first.size + second.size - sum(self._shared.values()) > MAX_STORAGE:
            self._views.popitem(last=False)
            self._shared.clear()
