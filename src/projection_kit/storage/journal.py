"""SQLite reference journal. One exclusive engine owner per file."""

import sqlite3
from collections.abc import Iterable
from itertools import batched
from os import PathLike
from uuid import uuid4

from pydantic import BaseModel

from ..configuration import defaults
from ..contracts.models import Change, Contracts, Observation, Row
from ..merkle.tree import key_prefix
from ..publication.batch import check_watermark, group_revisions, plan
from ..recovery.metadata import MAX_VIEWS, tick
from ..synchronization.history import history_record
from .sqlite import SQLiteStore, database_operation, install_leaf

__all__ = ["Journal"]


class Journal[T: BaseModel](SQLiteStore):
    """Keep current rows, source progress and replay history in SQLite.

    Use as a context manager. Prefer open_projection for writer ownership.

    Args:
        model: Pydantic class for row values.
        path: Filename for durable state. The default ":memory:" is temporary.
        retention: Positive number of recent changes to keep for replay.

    Raises:
        TypeError: The row model is not a concrete Pydantic class.
        ValueError: Retention is not a positive integer.
        StorageError: SQLite could not open or initialize the journal.
    """

    @database_operation("open journal")
    def __init__(
        self,
        model: type[T],
        path: str | PathLike[str] = ":memory:",
        retention: int = defaults.RETENTION,
    ):
        """Open SQLite and prepare schema upgrades before exposing journal state."""
        defaults.positive_int("retention", retention)
        self.retention = retention
        self.model = model
        self._contracts = Contracts(model)
        self.db = sqlite3.connect(path)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS state (
                id INTEGER PRIMARY KEY CHECK(id=1), generation TEXT, head INTEGER, mark INTEGER);
            CREATE TABLE IF NOT EXISTS current (
                key TEXT PRIMARY KEY, revision INTEGER, payload TEXT, leaf_v1 BLOB);
            CREATE TABLE IF NOT EXISTS repair_views (id TEXT PRIMARY KEY, seq INTEGER, manifest TEXT);
            CREATE TABLE IF NOT EXISTS history (seq INTEGER PRIMARY KEY, payload TEXT, checksum_v1 BLOB);
        """)
        install_leaf(self.db, "current")
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            if not self.db.execute(
                "SELECT 1 FROM pragma_table_info('history') WHERE name='checksum_v1'"
            ).fetchone():
                self.db.execute("ALTER TABLE history ADD COLUMN checksum_v1 BLOB")
            if not self.db.execute(
                "SELECT 1 FROM pragma_table_info('state') WHERE name='repair_v1'"
            ).fetchone():
                self.db.execute("ALTER TABLE state ADD COLUMN repair_v1 TEXT")
            if not self.db.execute(
                "SELECT 1 FROM pragma_table_info('current') WHERE name='prefix_v1'"
            ).fetchone():
                self.db.execute("ALTER TABLE current ADD COLUMN prefix_v1 TEXT")
                self.db.create_function("pk_prefix", 1, key_prefix)
                self.db.execute(
                    "UPDATE current SET prefix_v1=pk_prefix(key) WHERE payload IS NOT NULL"
                )
            self.db.execute(
                "CREATE INDEX IF NOT EXISTS repair_paths ON current(prefix_v1) WHERE payload IS NOT NULL"
            )
            self.db.execute(
                "INSERT OR IGNORE INTO state(id,generation,head,mark) VALUES(1,?,0,0)",
                (uuid4().hex,),
            )
        self.generation: str = self.db.execute("SELECT generation FROM state").fetchone()[0]

    @property
    @database_operation("read head of journal")
    def head(self) -> int:
        """Return the last committed change sequence, or zero before the first change."""
        return int(self.db.execute("SELECT head FROM state").fetchone()[0])

    @property
    @database_operation("read watermark of journal")
    def watermark(self) -> int:
        """Return the persisted source checkpoint used to resume ingestion."""
        return int(self.db.execute("SELECT mark FROM state").fetchone()[0])

    @database_operation("write journal")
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
        count, observations = group_revisions(batch)
        if not observations and mark is None:
            return []
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            head, watermark, clocks = self.db.execute(
                "SELECT head,mark,repair_v1 FROM state"
            ).fetchone()
            check_watermark(mark, watermark)
            stored = {}
            for group in batched(observations, 500):
                placeholders = ",".join("?" for _ in group)
                stored.update(
                    {
                        key: (rev, data)
                        for key, rev, data in self.db.execute(
                            f"SELECT key,revision,payload FROM current WHERE key IN ({placeholders})",
                            group,
                        )
                    }
                )
            pending = plan(self._contracts, head, observations, stored)
            changes = pending.changes
            head += len(changes)
            if pending.writes:
                self.db.executemany(
                    "INSERT OR REPLACE INTO current(key,revision,payload,leaf_v1,prefix_v1) VALUES(?,?,?,?,?)",
                    ((*write, key_prefix(write[0])) for write in pending.writes),
                )
            if changes:
                self.db.executemany(
                    "INSERT INTO history(seq,payload,checksum_v1) VALUES(?,?,?)",
                    (history_record(self.generation, c) for c in changes),
                )
                pruned = self.db.execute(
                    "DELETE FROM history WHERE seq<=?", (head - self.retention,)
                ).rowcount
            else:
                pruned = 0
            metadata = bool(changes) or (mark is not None and mark != watermark)
            if changes:
                self.db.execute(
                    "UPDATE state SET head=?,mark=COALESCE(?,mark),repair_v1=?",
                    (head, mark, tick(clocks, head - len(changes), changes)),
                )
            elif metadata:
                self.db.execute("UPDATE state SET mark=?", (mark,))
        pending.recorded(count, metadata, pruned)
        return changes

    async def _save_view(self, key: str, seq: int, payload: str) -> None:
        with database_operation("checkpoint repair"), self.db:
            saved = self.db.execute(
                """INSERT INTO repair_views VALUES(?,?,?) ON CONFLICT(id) DO UPDATE SET
                   seq=excluded.seq,manifest=excluded.manifest
                   WHERE typeof(repair_views.seq)<>'integer'
                      OR repair_views.seq>(SELECT head FROM state WHERE id=1)
                      OR excluded.seq>repair_views.seq
                      OR (excluded.seq=repair_views.seq AND excluded.manifest IS NOT repair_views.manifest)""",
                (key, seq, payload),
            )
            if not saved.rowcount:
                return
            self.db.execute(
                "DELETE FROM repair_views WHERE id IN (SELECT id FROM repair_views ORDER BY seq DESC,rowid DESC LIMIT -1 OFFSET ?)",
                (MAX_VIEWS,),
            )

    async def _load_view(self, key: str) -> tuple[str, str] | None:
        with database_operation("load repair"):
            row = self.db.execute(
                "SELECT manifest,repair_v1 FROM repair_views,state WHERE repair_views.id=? AND state.id=1",
                (key,),
            ).fetchone()
            return (row[0], row[1]) if row and row[1] else None

    async def _branch_rows(self, prefix: str, limit: int) -> list[str]:
        with database_operation("read repair branch"):
            return [
                r[0]
                for r in self.db.execute(
                    "SELECT payload FROM current INDEXED BY repair_paths WHERE prefix_v1=? AND payload IS NOT NULL LIMIT ?",
                    (prefix, limit),
                )
            ]

    def rows(self) -> Iterable[Row[T]]:
        """Stream a local snapshot without applying reader grants.

        Yields:
            Current rows across all topics, excluding tombstones. Iterate while the journal
            is open.

        Raises:
            StorageError: SQLite could not read the journal.
        """
        with database_operation("read journal snapshot"):
            for (data,) in self.db.execute("SELECT payload FROM current WHERE payload IS NOT NULL"):
                yield self._contracts.row.model_validate_json(data)

    @database_operation("read journal")
    def read(self, start: int, end: int) -> list[Change[T]] | None:
        """Read a contiguous range for a recovering subscriber.

        Args:
            start: Exclusive sequence already held by the reader.
            end: Inclusive sequence to reach.

        Returns:
            Ordered changes, or None if the full interval cannot be recovered.
        """
        if end - start > self.retention:
            return None
        # Verify raw bytes before SQLite tries to decode damaged text.
        records = self.db.execute(
            "SELECT CAST(payload AS BLOB),CAST(checksum_v1 AS BLOB) FROM history "
            "WHERE seq>? AND seq<=? ORDER BY seq",
            (start, end),
        )
        return self._contracts.history(records, start, end, self.generation)
