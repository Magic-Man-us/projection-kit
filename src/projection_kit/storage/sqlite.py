"""Shared SQLite ownership, error translation and connection lifetime."""

import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from pathlib import Path
from typing import Literal, Self

from ..contracts.errors import StorageError, WriterUnavailable


@contextmanager
def database_operation(operation: str) -> Iterator[None]:
    """Convert SQLite failures to storage errors and retain the driver exception."""
    try:
        yield
    except sqlite3.Error as exc:
        raise StorageError(f"SQLite failed to {operation}") from exc


@contextmanager
def ownership(path: Path | None) -> Iterator[None]:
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


class SQLiteStore:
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
        """Close the SQLite connection and release its resources.

        File-backed data survives closure. Closing an in-memory store discards it.

        Raises:
            StorageError: SQLite could not close the connection.
        """
        self.db.close()
        self.closed = True
