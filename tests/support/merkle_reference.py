"""Reference operations for comparing production Merkle updates with full rebuilds."""

from collections.abc import Iterable, Iterator
from operator import itemgetter

from pydantic import BaseModel

from projection_kit import Projection, Row, Scope
from projection_kit.contracts.models import Frame
from projection_kit.merkle.fingerprint import fingerprint
from projection_kit.merkle.tree import (
    Branch,
    Edit,
    Node,
    Work,
    _Leaf,
    _split,
    key_path,
    root_digest,
    tree,
    update_tree,
)
from projection_kit.recovery.protocol import Tree, repair_digest
from projection_kit.replica.sqlite import Replica
from projection_kit.synchronization.visibility import visibility_key

SCOPE = Scope(reader="a", tenant_id="test", policy_version="1", topics=frozenset({"payments"}))


def replica_tree[T: BaseModel](local: Replica[T], *, strict: bool = True) -> Tree:
    return Tree.build(local._leaves(strict=strict))


def tree_from_rows[T: BaseModel](rows: Iterable[Row[T]], typed: bool = True) -> Tree:
    """Rebuild a full reference tree for comparison with incremental indexes."""
    return Tree.build((row.key, repair_digest(row, typed)) for row in rows)


def differences(a: Node | None, b: Node | None) -> Iterator[str]:
    """Align compressed paths before comparing children. Skip equal subtrees."""
    if a is b or (a and b and a.digest == b.digest):
        return
    bit = max(
        a.bit if isinstance(a, Branch) else 0,
        b.bit if isinstance(b, Branch) else 0,
        (a.path ^ b.path).bit_length() if a and b else 0,
    )
    if not bit:
        if isinstance(a, _Leaf) and isinstance(b, _Leaf) and a.key != b.key:
            raise ValueError("record key hash collision")
        leaf = a or b
        assert isinstance(leaf, _Leaf)
        yield leaf.key
        return
    al, ar = _split(a, bit)
    bl, br = _split(b, bit)
    yield from differences(al, bl)
    yield from differences(ar, br)


def stored_root(leaves: Iterable[tuple[str, bytes | None]]) -> bytes | None:
    """Rebuild a single committed, authorized view. Missing leaves require snapshot fallback."""
    try:
        return root_digest(tree(leaves))
    except ValueError:
        return None


class MerkleIndex[T: BaseModel]:
    """One owner and visibility group. Accept only complete, engine-produced frames."""

    def __init__(self, owner: Projection[T], scope: Scope):
        self._owner = owner
        self._visibility = visibility_key(scope)
        self._node: Node | None = None
        self._seq: int | None = None

    @property
    def root(self) -> bytes:
        return root_digest(self._node)

    @property
    def size(self) -> int:
        return self._node.size if self._node else 0

    def advance(self, scope: Scope, frame: Frame[T]) -> Work:
        self._owner.ensure_active()
        visibility = visibility_key(scope)
        if visibility != self._visibility or frame.through.binding != self._owner.binding(scope):
            raise ValueError("incompatible index scope")
        if (
            frame.chunk is not None
            or frame.through.seq > self._owner.head
            or (self._seq is not None and frame.through.seq < self._seq)
            or (frame.start is not None and frame.start != self._seq)
        ):
            raise ValueError("index needs a complete snapshot or contiguous delta")
        edits: list[Edit] = [(key_path(key), key, None) for key in frame.removes]
        for row in frame.upserts:
            if not row.topics & scope.topics:
                raise ValueError("row outside index scope")
            edits.append((key_path(row.key), row.key, bytes.fromhex(fingerprint(row))))
        edits.sort(key=itemgetter(0))
        work = Work()
        base = None if frame.start is None else self._node
        self._node = update_tree(base, edits, 0, len(edits), work) if edits else base
        self._seq = frame.through.seq
        return work
