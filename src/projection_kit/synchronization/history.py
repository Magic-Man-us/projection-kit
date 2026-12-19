"""Journal encoding shared by SQLite, PostgreSQL and MySQL."""

from __future__ import annotations

import hashlib
from collections.abc import Iterable
from typing import TYPE_CHECKING

from pydantic import BaseModel, ValidationError

__all__: tuple[str, ...] = ()

if TYPE_CHECKING:
    from ..contracts.models import Change


def _checksum(generation: str, payload: str | bytes) -> bytes:
    """Bind the exact stored JSON (including sequence) to its journal generation."""
    digest = hashlib.sha256(b"projection-kit/history/v1\0")
    digest.update(generation.encode())
    digest.update(b"\0")
    digest.update(payload.encode() if isinstance(payload, str) else payload)
    return digest.digest()


def history_record[T: BaseModel](generation: str, change: Change[T]) -> tuple[int, str, bytes]:
    """Serialize once for both durable adapters. Hash before any database conversion."""
    payload = change.model_dump_json(round_trip=True)
    return change.seq, payload, _checksum(generation, payload)


def decode_history[T: BaseModel](
    model: type[Change[T]],
    records: Iterable[tuple[str | bytes, bytes | None]],
    start: int,
    end: int,
    generation: str,
) -> list[Change[T]] | None:
    """Reject the whole interval if any record lacks integrity or continuity."""
    changes: list[Change[T]] = []
    for seq, (data, checksum) in enumerate(records, start + 1):
        if not isinstance(data, str | bytes) or checksum != _checksum(generation, data):
            return None
        try:
            change = model.model_validate_json(data)
        except ValidationError:
            return None  # Decline the entire interval and use the scoped snapshot.
        if change.seq != seq or seq > end:
            return None
        changes.append(change)
    return changes if len(changes) == end - start else None
