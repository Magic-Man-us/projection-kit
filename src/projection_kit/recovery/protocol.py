"""Internal v1 Merkle exchange. No transport, authorization or database ownership."""

import hashlib
import json
from collections.abc import Iterable
from dataclasses import dataclass
from itertools import groupby, islice
from typing import Annotated, Literal, Self

from pydantic import BaseModel, Field, TypeAdapter, model_validator
from pydantic_core import to_json

from ..contracts.models import Contract, Cursor, Key, Resume, Row
from ..merkle.fingerprint import fingerprint_value
from ..merkle.tree import (
    Branch,
    Edit,
    Node,
    key_prefix,
    prefix_for,
    root_digest,
    tree,
    update_tree,
)
from .limits import (
    MAX_BATCH_ROWS,
    MAX_KEY_LENGTH,
    MAX_PATCH_ROWS,
    MAX_PREFIXES,
    MAX_PROOF_ROWS,
    MAX_REFINED_GROUPS,
    MAX_ROWS,
    REFINE_AT,
    Digest,
)
from .metadata import Prefix

__all__: tuple[str, ...] = ()

RecordKey = Annotated[str, Field(min_length=1, max_length=MAX_KEY_LENGTH)]


class ExchangeId(Contract):
    request_id: Key
    projection: str
    nonce: str = Field(pattern="^[0-9a-f]{32}$")


Fine = Annotated[str, Field(pattern="^[0-9a-f]{3}$")]


class Offer(ExchangeId):
    base: Cursor
    through: Cursor
    root: Digest
    branches: dict[Prefix, Digest] = Field(max_length=MAX_PREFIXES)
    # None preserves the original exchange. An empty map invites refinement.
    detail: dict[Fine, Digest] | None = Field(default=None, max_length=MAX_PREFIXES)


class Answer(ExchangeId):
    kind: Literal["repair-v1", "refine-v1", "detail-v1"]
    prefixes: tuple[Prefix | Fine, ...] = Field(max_length=MAX_PREFIXES, strict=False)
    leaves: dict[RecordKey, Digest] = Field(max_length=MAX_PROOF_ROWS)
    decline: bool

    @model_validator(mode="after")
    def _aligned(self) -> Self:
        width = 3 if self.kind == "detail-v1" else 2
        if any(len(p) != width for p in self.prefixes) or len(set(self.prefixes)) != len(
            self.prefixes
        ):
            raise ValueError("invalid proof prefixes")
        if self.kind == "refine-v1" and (
            self.leaves or not 1 <= len(self.prefixes) <= MAX_REFINED_GROUPS
        ):
            raise ValueError("invalid refinement request")
        return self


class Patch[T: BaseModel](ExchangeId):
    resume: Resume
    upserts: tuple[Row[T], ...]
    removes: tuple[Key, ...]

    @model_validator(mode="after")
    def _distinct(self) -> Self:
        keys = [*self.removes, *(row.key for row in self.upserts)]
        if len(keys) > MAX_PATCH_ROWS or len(keys) != len(set(keys)):
            raise ValueError("invalid repair operations")
        return self


def repair_digest[T: BaseModel](row: Row[T], typed: bool, digest: str | None = None) -> str:
    """Compute the negotiated digest from the authorized projection.

    Use digest only after checking the stored portable leaf. The Python
    encoding also preserves JSON numeric types. Never mix the two formats.
    """
    if digest is None:
        leaf, payload = fingerprint_value(row)
        projected = payload["value"]
    elif not typed:
        return digest
    else:
        leaf = digest
        projected = row.model_dump(mode="json", round_trip=True)["value"]
    return _digest(leaf, projected, typed)


def repair_entry[T: BaseModel](row: Row[T], typed: bool) -> tuple[str, bytes]:
    """Encode the same validated JSON projection used to compute the leaf."""
    leaf, payload = fingerprint_value(row)
    return _digest(leaf, payload["value"], typed), to_json(payload)


def _digest(leaf: str, projected: object, typed: bool) -> str:
    if not typed:
        return leaf
    # JavaScript has one number type. Python must also preserve 1 vs 1.0.
    value = json.dumps(
        projected,
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode()
    return hashlib.sha256(b"projection-kit/python/v1\0" + bytes.fromhex(leaf) + value).hexdigest()


_branches = TypeAdapter(dict[Prefix, Digest])


def branch_root(branches: dict[str, str]) -> str:
    """Collapse checked first-byte subtrees to leaves and combine their top eight bits."""
    checked = _branches.validate_python(branches, strict=True)
    edits: list[Edit] = [
        (int(p, 16) << 248, p, bytes.fromhex(d)) for p, d in sorted(checked.items())
    ]
    return root_digest(update_tree(None, edits, 0, len(edits))).hex()


def branch_hashes(root: Node | None, digits: int = 2) -> dict[str, str]:
    """Summarize nonempty prefixes at the requested hex width, skipping compressed gaps."""
    branches: dict[str, str] = {}

    def visit(node: Node) -> None:
        if isinstance(node, Branch) and node.bit > 256 - 4 * digits:
            visit(node.left)
            visit(node.right)
        else:
            branches[prefix_for(node.path, digits)] = node.digest.hex()

    if root:
        visit(root)
    return branches


def _checked(records: Iterable[tuple[str, str]]) -> Iterable[tuple[str, str]]:
    """Apply the same key and total inventory bounds to full and streamed builds."""
    for count, (key, digest) in enumerate(records, 1):
        if count > MAX_ROWS or not key or len(key) > MAX_KEY_LENGTH:
            raise ValueError("unsupported repair inventory")
        yield key, digest


@dataclass(slots=True)
class Tree:
    """A complete root and branch map with a possibly partial set of comparison leaves."""

    root: str
    branches: dict[str, str]
    leaves: dict[str, tuple[str, str]]

    @classmethod
    def build(cls, records: Iterable[tuple[str, str]], *, digits: Literal[2, 3] = 2) -> Self:
        """Build a scoped tree from unique keys. Reject invalid keys and oversized inventories."""
        leaves: dict[str, tuple[str, str]] = {}
        for key, digest in _checked(records):
            if key in leaves:
                raise ValueError("unsupported repair inventory")
            leaves[key] = (key_prefix(key, digits), digest)
        root = tree((key, bytes.fromhex(digest)) for key, (_, digest) in leaves.items())
        return cls(root_digest(root).hex(), branch_hashes(root, digits), leaves)

    @classmethod
    def summarize(cls, records: Iterable[tuple[str, str]]) -> Self:
        """Seed a root and branches from verified SQLite rows in first-byte order.

        Construct a bucket root directly without collecting comparison leaves.
        Read one extra row to detect skew. The caller drains the remaining
        integrity checks if the optional index exceeds either budget.
        """
        branches: dict[str, str] = {}
        for prefix, bucket in groupby(_checked(records), key=lambda row: key_prefix(row[0])):
            if prefix in branches:
                raise ValueError("unordered repair inventory")
            rows = islice(bucket, MAX_BATCH_ROWS + 1)
            root = tree((key, bytes.fromhex(digest)) for key, digest in rows)
            if root is None or root.size > MAX_BATCH_ROWS:
                raise ValueError("unsupported repair bucket")
            branches[prefix] = root.digest.hex()
            del root
        return cls(branch_root(branches), branches, {})

    def subdivide(self, expected: dict[str, str] | None = None) -> Self:
        """Use four more key bits. Skip locally dirty groups matching the offer."""
        records = (
            (key, digest)
            for key, (prefix, digest) in self.leaves.items()
            if expected is None or self.branches.get(prefix) != expected.get(prefix)
        )
        return self.build(records, digits=3)

    def answer(self, offer: Offer) -> Answer:
        """Compare offered summaries and include local leaves only for differing groups."""
        if offer.detail:
            return self.subdivide(offer.branches)._compare(offer, offer.detail)
        return self._compare(offer, offer.branches)

    def _compare(self, offer: Offer, expected: dict[str, str]) -> Answer:
        """Ask for finer groups at most once. Decline a proof that exceeds the wire budget."""
        prefixes = tuple(
            k
            for k in self.branches.keys() | expected.keys()
            if self.branches.get(k) != expected.get(k)
        )
        wanted = set(prefixes)
        leaves = {key: digest for key, (prefix, digest) in self.leaves.items() if prefix in wanted}
        refine = (
            offer.detail == {}
            and 0 < len(prefixes) <= MAX_REFINED_GROUPS
            and len(leaves) >= REFINE_AT
            and not wanted.isdisjoint(offer.branches)
        )
        if len(prefixes) > MAX_PREFIXES or (not refine and len(leaves) > MAX_PROOF_ROWS):
            return decline(offer)
        return Answer(
            request_id=offer.request_id,
            projection=offer.projection,
            nonce=offer.nonce,
            kind="refine-v1" if refine else "detail-v1" if offer.detail else "repair-v1",
            prefixes=prefixes,
            leaves={} if refine else leaves,
            decline=False,
        )


def decline(offer: Offer) -> Answer:
    return Answer(
        request_id=offer.request_id,
        projection=offer.projection,
        nonce=offer.nonce,
        kind="repair-v1",
        prefixes=(),
        leaves={},
        decline=True,
    )


def difference(tree: Tree, answer: Answer) -> tuple[list[str], list[str]] | None:
    """The peer can only suppress its own rows. Never fetch records by a peer-supplied key."""
    wanted = set(answer.prefixes)
    width = 3 if answer.kind == "detail-v1" else 2
    if (
        answer.decline
        or answer.kind == "refine-v1"
        or any(key_prefix(key, width) not in wanted for key in answer.leaves)
    ):
        return None
    upserts = [
        key
        for key, (prefix, digest) in tree.leaves.items()
        if prefix in wanted and answer.leaves.get(key) != digest
    ]
    removes = [key for key in answer.leaves if key not in tree.leaves]
    if len(upserts) + len(removes) > MAX_PATCH_ROWS:
        return None
    return upserts, removes
