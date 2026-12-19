"""Shared SQLite ownership, error translation and connection lifetime."""

import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from os import PathLike
from pathlib import Path
from typing import Self

from ..contracts.errors import StorageError, WriterUnavailable

__all__: tuple[str, ...] = ()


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


class SQLiteStore:
    """Own a connection for the lifetime of a journal or local replica."""

    db: sqlite3.Connection
    closed = False

    @contextmanager
    def _initialize(
        self, path: str | PathLike[str], tables: dict[str, dict[str, str]], *, wal: bool = False
    ) -> Iterator[bool]:
        """Create an empty store atomically or check its layout before touching durable data.

        Both writers and replicas own dedicated files. A partial set of tables
        must never be treated as a new store with a fresh generation or receipt.
        Only declarations supplied by the adapter enter SQL identifiers.
        """
        self.db = sqlite3.connect(path)
        try:
            fresh = self.db.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone() is None
            if not fresh:
                for table, fields in tables.items():
                    actual = [
                        (name, kind, bool(required), bool(key))
                        for _, name, kind, required, _, key in self.db.execute(
                            "SELECT * FROM pragma_table_info(?)", (table,)
                        )
                    ]
                    expected = [
                        (name, spec.split()[0], "NOT NULL" in spec, "PRIMARY KEY" in spec)
                        for name, spec in fields.items()
                    ]
                    if actual != expected:
                        raise StorageError(
                            f"Unsupported SQLite schema for {table}. "
                            "Migrate the file offline or use a new path."
                        )
            if wal:
                self.db.execute("PRAGMA journal_mode=WAL")
            with self.db:
                self.db.execute("BEGIN IMMEDIATE")
                if fresh:
                    for table, fields in tables.items():
                        columns = ", ".join(f"{name} {spec}" for name, spec in fields.items())
                        self.db.execute(f"CREATE TABLE {table} ({columns})")
                yield fresh
        except BaseException:
            self.db.close()
            raise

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
