"""Compressed binary Merkle tree for keyed, hashed rows."""

from __future__ import annotations

from bisect import bisect_left
from collections.abc import Iterable
from dataclasses import dataclass
from hashlib import sha256
from operator import itemgetter

__all__: tuple[str, ...] = ()

_EMPTY = sha256(b"projection-kit/empty/v1").digest()
_BRANCH = b"projection-kit/branch/v1\0"


def key_path(key: str) -> int:
    return int.from_bytes(sha256(key.encode()).digest(), "big")


def prefix_for(path: int, digits: int = 2) -> str:
    return f"{path >> (256 - 4 * digits):0{digits}x}"


def key_prefix(key: str, digits: int = 2) -> str:
    """Use the first byte for storage, optionally one more nibble for proof refinement."""
    return prefix_for(key_path(key), digits)


@dataclass(frozen=True, slots=True)
class _Leaf:
    path: int
    key: str
    digest: bytes
    size: int = 1


@dataclass(frozen=True, slots=True)
class Branch:
    path: int  # Leftmost descendant, used to compare compressed prefixes.
    bit: int
    left: Node
    right: Node
    digest: bytes
    size: int


type Node = _Leaf | Branch
type Edit = tuple[int, str, bytes | None]


@dataclass(slots=True)
class Work:
    """Logical nodes visited and new immutable nodes allocated in one batch."""

    reads: int = 0
    writes: int = 0


def _split(node: Node | None, bit: int) -> tuple[Node | None, Node | None]:
    """Partition an existing subtree at a one-based bit position.

    Return its children at an exact split. Across a compressed gap all keys
    share the same direction, so the whole subtree belongs on one side.
    """
    if isinstance(node, Branch) and node.bit == bit:
        return node.left, node.right
    if node is not None and node.path & (1 << (bit - 1)):
        return None, node
    return node, None


def update_tree(
    node: Node | None, edits: list[Edit], lo: int, hi: int, work: Work | None = None
) -> Node | None:
    """Apply a sorted batch without mutating the previously published root.

    Args:
        node: Existing subtree, or None for an empty path.
        edits: One edit per key in ascending path order. None deletes a leaf.
        lo: First included edit.
        hi: First excluded edit.
        work: Optional counter for node visits and allocations across recursive calls.

    Returns:
        The original node for an unchanged subtree, the surviving child for
        a collapsed branch, or None when the last record disappears.

    Raises:
        ValueError: Several keys or edits resolve to the same leaf path.
    """
    if node is not None and work is not None:
        work.reads += 1
    if lo == hi:
        return node

    # Split at the highest differing bit across the old subtree and incoming keys.
    # A batch visits each affected prefix once, independent of insertion order.
    path, key, digest = edits[lo]
    differing = path ^ edits[hi - 1][0]
    if node is not None:
        differing |= path ^ node.path
    bit = max(differing.bit_length(), node.bit if isinstance(node, Branch) else 0)
    if not bit:
        if hi != lo + 1 or (isinstance(node, _Leaf) and node.key != key):
            raise ValueError("record key hash collision")
        if digest is None:
            return None
        if node is not None and node.digest == digest:
            return node
        if work is not None:
            work.writes += 1
        return _Leaf(path, key, digest)

    mask = 1 << (bit - 1)
    boundary = (path >> bit << bit) | mask
    mid = bisect_left(edits, boundary, lo, hi, key=itemgetter(0))
    left, right = _split(node, bit)
    new_left = update_tree(left, edits, lo, mid, work)
    new_right = update_tree(right, edits, mid, hi, work)
    if new_left is None:
        return new_right
    if new_right is None:
        return new_left
    if new_left is left and new_right is right:
        return node
    if work is not None:
        work.writes += 1
    parent = sha256(_BRANCH + bytes([bit - 1]) + new_left.digest + new_right.digest).digest()
    return Branch(new_left.path, bit, new_left, new_right, parent, new_left.size + new_right.size)


def root_digest(node: Node | None) -> bytes:
    """Return the canonical empty digest when the last key has been removed."""
    return node.digest if node else _EMPTY


def tree(leaves: Iterable[tuple[str, bytes | None]]) -> Node | None:
    """Build a fresh tree from unique keys with complete 32-byte leaf digests."""
    edits: list[Edit] = []
    for key, digest in leaves:
        if not isinstance(digest, bytes) or len(digest) != 32:
            raise ValueError("missing fingerprint")
        edits.append((key_path(key), key, digest))
    edits.sort(key=itemgetter(0))
    return update_tree(None, edits, 0, len(edits))
