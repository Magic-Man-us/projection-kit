"""Mutation batches, committed receipts and retention policy."""

from typing import Annotated, Self

from pydantic import BaseModel, Field, model_validator

from ..contracts.identity import MAX_POSITION
from ..contracts.models import Contract, Key, Position, instance

__all__ = ["Mutation", "PruneResult", "RetentionPolicy", "WriteReceipt", "WriteRequest"]


class Mutation[T: BaseModel](Contract):
    """An explicit null is a deletion. Omitting value is invalid.

    Args:
        key: Stable document identifier.
        value: Replacement object or explicit None to delete.
    """

    key: Key
    value: Annotated[T, instance] | None


class WriteRequest[T: BaseModel](Contract):
    """Retry one logical batch with the same request ID and identical contents.

    Args:
        request_id: Stable ID for one logical transaction.
        records: One to 500 distinct mutations.
    """

    request_id: Key = Field(max_length=128)
    records: tuple[Mutation[T], ...] = Field(min_length=1, max_length=500, strict=False)

    @model_validator(mode="after")
    def _distinct(self) -> Self:
        """Reject duplicate keys before reserving revisions.

        Returns:
            The write request in the original mutation order.

        Raises:
            ValueError: A key occurs more than once in the batch.
        """
        if len({r.key for r in self.records}) != len(self.records):
            raise ValueError("duplicate document key")
        return self


class WriteReceipt(Contract):
    """Committed source positions, independent of downstream projection cursors.

    Args:
        request_id: Correlation ID for the committed transaction.
        first: First allocated revision, inclusive.
        last: Last allocated revision, inclusive.
    """

    request_id: Key
    first: int
    last: int


class RetentionPolicy(Contract):
    """Empty consumers keep all tombstones. None keeps all request receipts.

    Args:
        consumers: Reader names whose checkpoints protect deletions.
        keep_receipts: Number of recent request IDs to retain, or None for all.
        batch_size: Maximum deletions per table per call.
    """

    consumers: frozenset[Key] = frozenset()
    keep_receipts: int | None = Field(default=None, ge=1, le=MAX_POSITION)
    batch_size: int = Field(default=500, ge=1, le=500)


class PruneResult(Contract):
    """Deleted rows in one committed maintenance transaction.

    Args:
        tombstones: Deletions retired after all readers advanced.
        receipts: Expired request IDs removed.
    """

    tombstones: Position
    receipts: Position
