"""One revision and deduplication policy for every journal."""

import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass

from pydantic import BaseModel

from ..contracts.errors import RevisionConflict
from ..contracts.identity import MAX_POSITION, identity_data
from ..contracts.models import Change, Contracts, Observation, Row, same_fields
from ..merkle.fingerprint import stored_leaf
from ..observability.signals import telemetry

__all__: tuple[str, ...] = ()

type Revisions[T: BaseModel] = dict[str, dict[int, Observation[T]]]


def same_row[T: BaseModel](left: Row[T] | None, right: Row[T] | None) -> bool:
    """Equal instants with different offsets can still produce different wire data."""
    if left is right:
        return True
    if left is None or right is None or not same_fields(left, right):
        return False
    if left.value.model_dump_json(round_trip=True) == right.value.model_dump_json(round_trip=True):
        return True
    # Canonicalize unordered containers only when the raw encodings differ.
    return json.dumps(identity_data(left.value), sort_keys=True) == json.dumps(
        identity_data(right.value), sort_keys=True
    )


def check_watermark(mark: int | None, current: int) -> None:
    """Both durable backends store nondecreasing signed 64-bit checkpoints."""
    if mark is None:
        return
    if type(mark) is not int or not 0 <= mark <= MAX_POSITION:
        raise ValueError("watermark must be a nonnegative signed 64-bit integer")
    if mark < current:
        raise ValueError("watermark regression")


def group_revisions[T: BaseModel](batch: Iterable[Observation[T]]) -> tuple[int, Revisions[T]]:
    """Detect contradictions before selecting winners, even for superseded revisions."""
    result: Revisions[T] = {}
    count = 0
    for obs in batch:
        count += 1
        revisions = result.setdefault(obs.key, {})
        previous = revisions.setdefault(obs.revision, obs)
        if not same_row(previous.row, obs.row):
            raise RevisionConflict("conflicting source revision")
    return count, result


@dataclass(frozen=True, slots=True)
class Batch[T: BaseModel]:
    writes: list[tuple[str, int, str | None, bytes | None]]
    changes: list[Change[T]]
    stale: int
    duplicates: int

    def recorded(self, total: int, metadata: bool, pruned: int) -> None:
        signals = telemetry()
        signals._count("observations", total)
        signals._count("stale", self.stale)
        signals._count("duplicates", self.duplicates)
        signals._count("coalesced", total - len(self.writes) - self.stale - self.duplicates)
        signals._count("db_writes", len(self.writes) + len(self.changes) + int(metadata) + pruned)


def plan[T: BaseModel](
    contracts: Contracts[T],
    head: int,
    observations: Revisions[T],
    stored: Mapping[str, tuple[int, str | None]],
) -> Batch[T]:
    writes: list[tuple[str, int, str | None, bytes | None]] = []
    changes: list[Change[T]] = []
    stale = duplicates = 0
    for key, revisions in observations.items():
        obs = revisions[max(revisions)]
        old = stored.get(key)
        if old and old[0] > obs.revision:
            stale += 1
            continue
        before = contracts.row.model_validate_json(old[1]) if old and old[1] else None
        after = obs.row
        if old and old[0] in revisions and not same_row(before, revisions[old[0]].row):
            raise RevisionConflict("conflicting source revision")
        if old and old[0] == obs.revision:
            duplicates += 1
            continue
        payload = None
        if after is not None:
            payload, after = contracts.encode(after)
        if same_row(before, after):
            # Preserve the exact stored bytes. Replicas receive no event
            # for a revision-only write, so their leaf must stay valid.
            payload = old[1] if old else None
        else:
            changes.append(
                contracts.change(seq=head + len(changes) + 1, key=key, before=before, after=after)
            )
        writes.append((key, obs.revision, payload, stored_leaf(payload)))
    return Batch(writes, changes, stale, duplicates)
