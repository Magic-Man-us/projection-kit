"""The single-writer contract and SQLite error boundary."""

import sqlite3
from collections.abc import Iterable, Iterator
from contextlib import closing, contextmanager
from pathlib import Path
from typing import Literal, Protocol, Self

from pydantic import BaseModel

from .errors import StorageError, WriterUnavailable
from .models import Change, Observation, Row

__all__ = ["Storage"]


@contextmanager
def _ownership(path: Path | None) -> Iterator[None]:
    """Acquire and release a nonblocking SQLite lock on the owning thread."""
    if path is None:
        yield
        return
    with database_operation("open ownership lock"):
        connection = sqlite3.connect(str(path) + ".owner", timeout=0)
    with closing(connection) as lock:
        try:
            lock.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError as exc:
            if getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_BUSY:
                raise WriterUnavailable("local journal already owned") from exc
            raise StorageError("SQLite ownership lock failed") from exc
        yield


def install_leaf(db: sqlite3.Connection, table: Literal["current", "items"]) -> None:
    """Old rows remain explicitly unindexed until replaced."""
    if not db.execute(
        "SELECT 1 FROM pragma_table_info(?) WHERE name='leaf_v1'", (table,)
    ).fetchone():
        db.execute(f"ALTER TABLE {table} ADD COLUMN leaf_v1 BLOB")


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


@contextmanager
def database_operation(operation: str) -> Iterator[None]:
    try:
        yield
    except sqlite3.Error as exc:
        raise StorageError(f"SQLite failed to {operation}") from exc


class _SQLiteStore:
    """Own a connection for the lifetime of a journal or local replica."""

    db: sqlite3.Connection
    closed = False

    def __enter__(self) -> Self:
        """Use the SQLite connection opened during construction.

        Returns:
            This journal or replica. Entry does not reopen a closed connection.
        """
        return self

    def __exit__(self, *exc: object) -> None:
        """Close the connection while retaining committed data in file-backed stores.

        Args:
            *exc: Exception details supplied by the context manager protocol.
                Errors from the block propagate to the caller.

        Raises:
            StorageError: SQLite could not close the connection.
        """
        self.close()

    @database_operation("close SQLite store")
    def close(self) -> None:
        """Close the SQLite connection and release its resources."""
        self.db.close()
        self.closed = True
