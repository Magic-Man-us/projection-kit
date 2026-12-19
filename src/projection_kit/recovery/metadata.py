"""Durable repair metadata shared by journals and recovery. No adapter dependencies."""

from hashlib import sha256
from typing import Annotated, Protocol, runtime_checkable

from pydantic import BaseModel, Field

from ..contracts.models import Change, Contract
from ..merkle.tree import key_prefix
from .limits import MAX_PREFIXES

__all__: tuple[str, ...] = ()

Prefix = Annotated[str, Field(pattern="^[0-9a-f]{2}$")]
MAX_VIEWS = 128


@runtime_checkable
class CheckpointStore(Protocol):
    """Optional operations for a journal that can persist scoped repair summaries."""

    async def _save_view(self, key: str, seq: int, payload: str) -> None: ...
    async def _load_view(self, key: str) -> tuple[str, str] | None: ...
    async def _branch_rows(self, prefix: str, limit: int) -> list[str]: ...


class Clocks(Contract):
    head: int
    changed: dict[Prefix, int]


def pack(key: str, raw: str) -> str:
    return sha256((key + raw).encode()).hexdigest() + raw


def unpack(key: str, encoded: object) -> str:
    if not isinstance(encoded, str) or pack(key, encoded[64:]) != encoded:
        raise ValueError("invalid repair checkpoint")
    return encoded[64:]


def tick[T: BaseModel](raw: str | None, head: int, changes: list[Change[T]]) -> str:
    """Advance prefix clocks in the existing fenced state write, including removals."""
    try:
        clocks = Clocks.model_validate_json(unpack("clocks", raw)) if raw else None
    except ValueError:
        clocks = None
    if clocks and clocks.head == head:
        changed = clocks.changed
    else:
        # Absent or invalid metadata cannot establish the last edit of any prefix.
        changed = {f"{i:02x}": head for i in range(MAX_PREFIXES)} if head else {}
    for change in changes:
        changed[key_prefix(change.key)] = change.seq
    return pack("clocks", Clocks(head=head + len(changes), changed=changed).model_dump_json())
