"""The single-writer journal contract, independent of the storage driver."""

from collections.abc import Iterable
from typing import Protocol

from pydantic import BaseModel

from ..contracts.models import Change, Observation, Row

__all__ = ["Storage"]


class Storage[T: BaseModel](Protocol):
    """Implement this synchronous single-writer journal contract to back Engine."""

    @property
    def model(self) -> type[T]:
        """Return the Pydantic class used to decode stored row values."""
        ...

    @property
    def generation(self) -> str:
        """Return the stable journal ID used to invalidate cursors after replacement."""
        ...

    @property
    def head(self) -> int:
        """Return the last committed change sequence, or zero before the first change."""
        ...

    @property
    def watermark(self) -> int:
        """Return the persisted source checkpoint used to resume ingestion."""
        ...

    def apply(self, batch: Iterable[Observation[T]], mark: int | None = None) -> list[Change[T]]:
        """Commit rows, ordered history and source progress atomically.

        Args:
            batch: Observations to reconcile by key and revision.
            mark: Optional nondecreasing source checkpoint.

        Returns:
            Only changes that committed, in contiguous sequence order.

        Raises:
            RevisionConflict: Conflicting values share a key and revision.
            ValueError: The checkpoint would move backwards.
        """
        ...

    def rows(self) -> Iterable[Row[T]]:
        """Read the materialized inventory.

        Returns:
            Current rows across all topics, excluding tombstones. The caller applies reader
            permissions.
        """
        ...

    def read(self, start: int, end: int) -> list[Change[T]] | None:
        """Read a contiguous range for a recovering subscriber.

        Args:
            start: Exclusive sequence already held by the reader.
            end: Inclusive sequence to reach.

        Returns:
            Ordered changes, or None if the full interval cannot be recovered.
        """
        ...
