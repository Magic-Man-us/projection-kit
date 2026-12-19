"""Transactional first-byte summaries for Python SQLite mirrors."""

import sqlite3
from collections.abc import Callable, Iterable

from ..observability.signals import telemetry
from ..recovery.limits import (
    MAX_BATCH_PREFIXES,
    MAX_BATCH_ROWS,
    MAX_LOCAL_ROWS,
    MAX_REFRESH_ROWS,
    REFRESH_AT,
)
from ..recovery.protocol import Tree, branch_root


def install(db: sqlite3.Connection) -> None:
    """Install idempotent range tracking. Older rows remain unindexed until rewritten."""
    if not db.execute("SELECT 1 FROM pragma_table_info('items') WHERE name='prefix'").fetchone():
        db.execute("ALTER TABLE items ADD COLUMN prefix TEXT")
    db.executescript("""
        CREATE INDEX IF NOT EXISTS repair_range ON items(prefix);
        CREATE TABLE IF NOT EXISTS repair_branches(prefix TEXT PRIMARY KEY, digest TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS repair_dirty(prefix TEXT PRIMARY KEY);
        CREATE TRIGGER IF NOT EXISTS repair_add AFTER INSERT ON items BEGIN
            INSERT INTO repair_dirty VALUES(coalesce(NEW.prefix,'')) ON CONFLICT DO NOTHING;
        END;
        CREATE TRIGGER IF NOT EXISTS repair_drop AFTER DELETE ON items BEGIN
            INSERT INTO repair_dirty VALUES(coalesce(OLD.prefix,'')) ON CONFLICT DO NOTHING;
        END;
        CREATE TRIGGER IF NOT EXISTS repair_edit AFTER UPDATE ON items BEGIN
            INSERT INTO repair_dirty VALUES(coalesce(OLD.prefix,'')) ON CONFLICT DO NOTHING;
            INSERT INTO repair_dirty VALUES(coalesce(NEW.prefix,'')) ON CONFLICT DO NOTHING;
        END;
    """)


def save(db: sqlite3.Connection, summary: Tree | None) -> None:
    """Replace all summaries and clear dirty markers within the caller's transaction."""
    db.execute("DELETE FROM repair_dirty")
    _store(db, summary)


def _branches(db: sqlite3.Connection) -> dict[str, str]:
    """The empty prefix stores the root alongside the nonempty buckets."""
    return dict(db.execute("SELECT prefix,digest FROM repair_branches"))


def _store(db: sqlite3.Connection, summary: Tree | None) -> None:
    """Persist only changed summaries, preserving any outstanding dirty markers."""
    previous = _branches(db)
    current = {**summary.branches, "": summary.root} if summary else {}
    db.executemany(
        "DELETE FROM repair_branches WHERE prefix=?",
        ((p,) for p in previous.keys() - current.keys()),
    )
    db.executemany(
        "INSERT OR REPLACE INTO repair_branches VALUES(?,?)",
        ((p, d) for p, d in current.items() if previous.get(p) != d),
    )


def inventory(
    db: sqlite3.Connection,
    expected: dict[str, str] | None,
    read: Callable[[str | None, int], Iterable[tuple[str, str]]],
) -> Tree:
    """Reconstruct the local root and only the leaves needed for comparison.

    Args:
        db: SQLite replica connection owned by the current worker.
        expected: Offered bucket hashes, or None for verification after a patch.
        read: Read a prefix up to the given limit. (None, 0) requests all rows.

    An incomplete index requires a full read. Indexed reads include dirty
    prefixes even when cached hashes agree. An overflow raises ValueError
    instead of returning a partial proof. This function never saves progress.
    """
    branches = _branches(db)
    root = branches.pop("", None)
    dirty = {p for (p,) in db.execute("SELECT prefix FROM repair_dirty")}
    telemetry().count("repair_work", len(dirty), kind="dirty_buckets")
    if (
        not root
        or "" in dirty
        or db.execute("SELECT 1 FROM items WHERE prefix IS NULL LIMIT 1").fetchone()
        or branch_root(branches) != root
    ):
        return Tree.build(read(None, 0))
    if expected is not None:
        dirty.update(
            p for p in branches.keys() | expected.keys() if branches.get(p) != expected.get(p)
        )
    if not dirty:
        return Tree(root, branches, {})

    def records() -> Iterable[tuple[str, str]]:
        remaining = MAX_LOCAL_ROWS
        for prefix in dirty:
            for key, digest in read(prefix, remaining + 1):
                if not remaining:
                    telemetry().count("repair_decisions", reason="local_budget")
                    raise ValueError("repair comparison budget exceeded")
                remaining -= 1
                yield key, digest

    partial = Tree.build(records())
    telemetry().count("repair_work", len(partial.leaves), kind="inspected_rows")
    for p in dirty:
        branches.pop(p, None)
    branches.update(partial.branches)
    return Tree(branch_root(branches), branches, partial.leaves)


def refresh(
    db: sqlite3.Connection,
    read: Callable[[str, int], Iterable[tuple[str, str]]],
) -> None:
    """Drain accumulated local edits before comparison, without advancing progress."""
    if db.in_transaction:
        return
    pending = [p for (p,) in db.execute("SELECT prefix FROM repair_dirty ORDER BY prefix")]
    if len(pending) < REFRESH_AT or "" in pending:
        return
    remaining = MAX_REFRESH_ROWS
    while pending and remaining:
        with db:
            db.execute("BEGIN IMMEDIATE")
            branches = _branches(db)
            root = branches.pop("", None)
            if not root or branch_root(branches) != root:
                return
            refreshed = []
            allowance = min(remaining, MAX_BATCH_ROWS)
            for prefix in pending[:MAX_BATCH_PREFIXES]:
                rows = list(read(prefix, allowance + 1))
                if len(rows) > allowance:
                    break
                partial = Tree.build(rows)
                branches.pop(prefix, None)
                branches.update(partial.branches)
                refreshed.append((prefix,))
                allowance -= len(rows)
                remaining -= len(rows)
            if not refreshed:
                return
            db.executemany("DELETE FROM repair_dirty WHERE prefix=?", refreshed)
            _store(db, Tree(branch_root(branches), branches, {}))
        del pending[: len(refreshed)]
        telemetry().count("repair_work", len(refreshed), kind="refreshed_buckets")


def audit(
    db: sqlite3.Connection, after: str, read: Callable[[str, int], Iterable[tuple[str, str]]]
) -> str:
    """Rotate through clean summaries. A mismatch must remain dirty for repair."""
    with db:
        db.execute("BEGIN IMMEDIATE")
        entry = db.execute(
            """SELECT prefix,digest FROM repair_branches WHERE prefix<>''
            AND prefix NOT IN (SELECT prefix FROM repair_dirty)
            ORDER BY prefix<=?,prefix LIMIT 1""",
            (after,),
        ).fetchone()
        if not entry:
            return after
        prefix, expected = entry
        mismatch = False
        rows: list[tuple[str, str]] = []
        try:
            rows.extend(read(prefix, MAX_BATCH_ROWS + 1))
            if len(rows) > MAX_BATCH_ROWS:
                telemetry().count("repair_work", kind="audit_overflow")
            else:
                mismatch = Tree.build(rows).branches.get(prefix) != expected
        except ValueError:
            # An invalid row may fail before hashing. Mark its bucket dirty so
            # the rotation can continue. SQLite failures still roll back.
            mismatch = True
        if mismatch:
            db.execute("INSERT OR IGNORE INTO repair_dirty VALUES (?)", (prefix,))
            telemetry().count("errors", operation="repair_integrity")
        telemetry().count("repair_work", len(rows), kind="audited_rows")
        return str(prefix)
