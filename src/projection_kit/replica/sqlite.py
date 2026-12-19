"""One local file per identity and subscription. Commit data and progress together."""

import sqlite3
from collections.abc import Iterable
from contextlib import nullcontext
from hashlib import sha256
from itertools import batched, chain
from os import PathLike
from time import monotonic, time_ns
from typing import Literal

from pydantic import BaseModel, TypeAdapter

from ..contracts.errors import ReplayError
from ..contracts.identity import identity_hash
from ..contracts.models import Contracts, Cursor, Frame, Resume, Row
from ..merkle.fingerprint import stored_leaf
from ..merkle.tree import key_prefix
from ..observability.signals import Operation, duration, telemetry
from ..recovery.limits import AUDIT_SECONDS
from ..recovery.protocol import Answer, Offer, Patch, Tree, decline, repair_digest
from ..storage.sqlite import SQLiteStore, database_operation, install_leaf
from . import index as replica_index

__all__ = ["Replica"]

_progress = TypeAdapter(Cursor | Resume)


class Replica[T: BaseModel](SQLiteStore):
    """Apply frames to a local SQLite copy for one authorized view.

    Args:
        model: Pydantic class used to decode row values.
        path: Dedicated database file for this subscription, or ":memory:"
            for a temporary replica. Close the replica on exit.

    Raises:
        TypeError: The row model is not a concrete Pydantic class.
        StorageError: SQLite could not open or initialize the replica.
    """

    @database_operation("open replica")
    def __init__(self, model: type[T], path: str | PathLike[str] = ":memory:"):
        self._contracts = Contracts(model)
        self.db = sqlite3.connect(path)
        self.db.executescript("""
            CREATE TEMP TABLE staged (
                key TEXT PRIMARY KEY, payload TEXT, leaf_v1 BLOB, prefix TEXT, guard BLOB NOT NULL
            );
            CREATE TEMP TABLE transfer (snapshot TEXT, next_index INTEGER, token TEXT, expected INTEGER);
            CREATE TABLE IF NOT EXISTS items (key TEXT PRIMARY KEY, payload TEXT, leaf_v1 BLOB);
            CREATE TABLE IF NOT EXISTS progress (id INTEGER PRIMARY KEY CHECK(id=1), token TEXT);
        """)

        install_leaf(self.db, "items")
        replica_index.install(self.db)
        self._next_check = 0.0
        self._checked = ""

    def _encoded(self, row: Row[T]) -> tuple[str, str, bytes | None, str]:
        payload, _ = self._contracts.encode(row)
        return row.key, payload, stored_leaf(payload), key_prefix(row.key)

    @staticmethod
    def _seal(key: bytes, payload: bytes, leaf: bytes | None, digest: bytes) -> bytes:
        """Bind the validated bytes and both fingerprints until the final SQLite copy.

        The key has an explicit length, the leaf a presence tag and the repair
        digest a fixed width. No staged metadata survives the atomic swap.
        """
        return sha256(
            len(key).to_bytes(8) + key + (b"0" if leaf is None else b"1" + leaf) + digest + payload
        ).digest()

    def _staged(self, row: Row[T], *, indexed: bool) -> tuple[str, str, bytes | None, str, bytes]:
        """Validate round-trip fidelity and compute each digest once on receipt."""
        key, payload, leaf, prefix = self._encoded(row)
        # Only a complete unsigned frame is known up front to need no repair digest.
        digest = bytes.fromhex(self._guard(row, payload, leaf)) if indexed else bytes(32)
        seal = self._seal(key.encode(), payload.encode(), leaf, digest)
        return key, payload, leaf, prefix, digest + seal

    @staticmethod
    def _guard(row: Row[T], payload: str, leaf: bytes | None) -> str:
        """Use the Python repair digest, falling back to exact JSON outside v1's range."""
        return repair_digest(row, True, leaf.hex()) if leaf is not None else identity_hash(payload)

    @property
    def model(self) -> type[T]:
        """Return the Pydantic value type expected in incoming rows."""
        return self._contracts.model

    @property
    @database_operation("read cursor of replica")
    def progress(self) -> Cursor | Resume | None:
        """Return the last committed cursor or signed receipt, if any."""
        rec = self.db.execute("SELECT token FROM progress").fetchone()
        return _progress.validate_json(rec[0]) if rec else None

    @property
    def cursor(self) -> Cursor | None:
        """Return the committed position, including when stored in a signed receipt."""
        progress = self.progress
        return progress.cursor if isinstance(progress, Resume) else progress

    @property
    def resume(self) -> Resume | None:
        """Return the signed receipt for reconnect, or None for unsigned or new state."""
        progress = self.progress
        return progress if isinstance(progress, Resume) else None

    def apply(
        self, frame: Frame[T], *, resume: Resume | None = None, commit_started_ns: int | None = None
    ) -> None:
        """Commit a frame locally, staging partial snapshots until the last chunk.

        Args:
            frame: Next scoped delta or ordered snapshot part.
            resume: Signed receipt matching the completed frame, if supplied.
            commit_started_ns: Optional server commit start in Unix nanoseconds
                for delivery latency measurements.

        Raises:
            ReplayError: Scope, sequence, receipt or snapshot order is inconsistent.
        """
        self._receive(frame, resume, commit_started_ns)

    @database_operation("write replica")
    def _receive(
        self, frame: Frame[T], resume: Resume | None, commit_started_ns: int | None = None
    ) -> bool:
        """An equal cursor confirms readiness. An older delta cannot report progress."""
        with telemetry().operation(Operation.REPLICA):
            with duration("snapshot_install") if frame.start is None else nullcontext():
                result = self._apply(frame, resume)
            heartbeat = (
                result == "current"
                and not frame.upserts
                and not frame.removes
                and frame.start == frame.through.seq
            )
            if resume and (heartbeat or (result == "written" and frame.start is not None)):
                self._audit_if_due()
            if result == "written" and frame.commit_cursor is not None:
                if (
                    commit_started_ns is not None
                    and frame.start is not None
                    and (frame.upserts or frame.removes)
                ):
                    elapsed = time_ns() - commit_started_ns
                    if elapsed < 0:
                        telemetry().count("clock_skew")
                    else:
                        telemetry().seconds("commit_to_replica", elapsed / 1e9)
                telemetry().count("replica_commits")
            return result != "stale"

    def _apply(
        self, frame: Frame[T], resume: Resume | None
    ) -> Literal["written", "current", "stale"]:
        """Commit a contiguous delta or a completed snapshot with its cursor in one transaction."""
        frame = self._contracts.frame.model_validate(frame)
        if resume and resume.cursor != frame.commit_cursor:
            raise ReplayError("receipt must describe a complete committed interval")
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            old = self.cursor
            if frame.start is None:
                if old and old.binding != frame.through.binding:
                    raise ReplayError("clear the previous scope before installing a new snapshot")
                if old and old.seq > frame.through.seq:
                    raise ReplayError("stale snapshot")
                self._stage(frame, resume)
                return "written"
            if not old or old.binding != frame.through.binding:
                raise ReplayError("scope mismatch")
            if frame.through.seq <= old.seq:
                return "current" if frame.through.seq == old.seq else "stale"
            if frame.start != old.seq:
                raise ReplayError("replay gap")
            if self._has_transfer():
                self._discard()
            if frame.removes or frame.upserts:
                self._write(frame.removes, frame.upserts)
            self._save_progress(resume or frame.through)

        return "written"

    def _write(self, removes: Iterable[str], upserts: Iterable[Row[T]]) -> None:
        """Apply keyed edits inside the caller's SQLite transaction."""
        self.db.executemany("DELETE FROM items WHERE key=?", ((k,) for k in removes))
        # Keep the rowid stable so an edit doesn't relocate every index entry.
        self.db.executemany(
            """INSERT INTO items(key,payload,leaf_v1,prefix) VALUES(?,?,?,?)
               ON CONFLICT(key) DO UPDATE SET
                   payload=excluded.payload, leaf_v1=excluded.leaf_v1, prefix=excluded.prefix""",
            map(self._encoded, upserts),
        )

    @duration("snapshot_verify")
    def _seed(self, signed: bool, expected: int) -> None:
        """Verify all snapshot rows before committing, even if indexing stops early."""
        # SQLite rowcount excludes side effects from AFTER triggers.
        if self.db.execute("SELECT count(*) FROM items").fetchone()[0] != expected:
            raise ReplayError("incomplete snapshot")
        records = iter(self._leaves(strict=True, staged=True, verify_only=not signed))
        summary = None
        try:
            try:
                if signed:
                    summary = Tree.summarize(records)
            finally:
                # A long key or row limit can stop the builder mid-snapshot.
                # Finish validation in the same transaction without retaining more rows.
                for _ in records:
                    pass
        except ReplayError:
            raise
        except ValueError:
            summary = None
        replica_index.save(self.db, summary)

    def _leaves(
        self,
        prefix: str | None = None,
        limit: int = 0,
        *,
        strict: bool = False,
        staged: bool = False,
        verify_only: bool = False,
    ) -> Iterable[tuple[str, str]]:
        """Recompute persisted fingerprints and verify bucket placement.

        Strict reads reject damage before saving summaries. Comparison reads
        flag bad payloads for replacement. Only an in-flight snapshot has
        temporary guards. Verify the exact installed bytes against those guards
        before reusing a digest. Later audits always recompute from storage.
        """
        # Decode bytes here so malformed SQLite text is a row error. Only
        # snapshot installation needs to consult the temporary staging table.
        guard_sql = "(SELECT guard FROM staged WHERE staged.key=items.key)" if staged else "NULL"
        sql = f"""SELECT CASE WHEN typeof(key)='text' THEN CAST(key AS BLOB) END,
                         CASE WHEN typeof(payload)='text' THEN CAST(payload AS BLOB) END,
                         CASE WHEN typeof(leaf_v1) IN ('blob','null') THEN leaf_v1 ELSE 0 END,
                         prefix, {guard_sql} FROM items"""
        rows = (
            self.db.execute(sql + (" ORDER BY prefix" if strict and not verify_only else ""))
            if prefix is None
            else self.db.execute(sql + " WHERE prefix=? LIMIT ?", (prefix, limit))
        )
        unsupported = False
        for raw_key, raw_payload, cached, bucket, guard in rows:
            # A binary key cannot be repaired by deleting its text equivalent.
            if not raw_key:
                raise ReplayError("invalid replica key type")
            try:
                key = raw_key.decode()
            except UnicodeDecodeError as exc:
                raise ReplayError("invalid replica key encoding") from exc
            # A full comparison may encounter unindexed legacy rows. A strict
            # installation must always have the correct prefix.
            if (strict or bucket is not None) and key_prefix(key) != bucket:
                raise ReplayError("invalid repair prefix")
            try:
                if raw_payload is None:
                    raise ValueError("invalid replica payload type")
                if staged:
                    if not isinstance(guard, bytes) or len(guard) != 64:
                        raise ValueError("missing staged guard")
                    if cached is not None and (not isinstance(cached, bytes) or len(cached) != 32):
                        raise ValueError("invalid staged leaf")
                    if self._seal(raw_key, raw_payload, cached, guard[:32]) != guard[32:]:
                        raise ValueError("staged digest mismatch")
                    if verify_only:
                        continue
                    digest = guard[:32].hex()
                    actual = cached
                else:
                    payload = raw_payload.decode()
                    row = self._decode_item(key, payload)
                    actual = stored_leaf(payload)
                    if actual != cached:
                        raise ValueError("leaf mismatch")
                    digest = self._guard(row, payload, actual)
                if actual is None:
                    if strict:
                        unsupported = True
                        continue
                    raise ValueError("unsupported fingerprint")
            except (ValueError, TypeError, KeyError) as exc:
                if strict:
                    raise ReplayError("invalid local leaf") from exc
                digest = "0" * 64
            yield key, digest
        if unsupported:
            raise ValueError("unsupported repair fingerprint")

    def _strict_leaves(self, prefix: str | None, limit: int) -> Iterable[tuple[str, str]]:
        return self._leaves(prefix, limit, strict=True)

    def _audit_if_due(self) -> None:
        """Spend at most one bucket per minute after signed progress or an idle heartbeat."""
        now = monotonic()
        if now < self._next_check:
            return
        self._next_check = now + AUDIT_SECONDS
        try:
            self._checked = replica_index.audit(self.db, self._checked, self._leaves)
        except Exception:
            # The frame already committed. A failed optional audit must not report a failed write.
            telemetry().count("errors", operation="repair_maintenance")

    @database_operation("compare authorized replica")
    def _answer(self, offer: Offer) -> Answer:
        """Compare against the current binding and cursor. A declined offer advances nothing."""
        if (
            self.cursor != offer.base
            or offer.base.binding != offer.through.binding
            or offer.through.seq < offer.base.seq
        ):
            raise ReplayError("repair scope or position changed")
        try:
            replica_index.refresh(self.db, self._strict_leaves)
            return replica_index.inventory(self.db, offer.branches, self._leaves).answer(offer)
        except ValueError:
            return decline(offer)

    def _repair(self, offer: Offer, patch: Patch[T]) -> None:
        """Require the exact offered interval and exchange identity before writing any rows."""
        previous = self.resume
        if (
            not previous
            or previous.cursor != offer.base
            or patch.resume.cursor != offer.through
            or patch.request_id != offer.request_id
            or patch.projection != offer.projection
            or patch.nonce != offer.nonce
        ):
            raise ReplayError("unexpected repair")
        self._install_repair(previous, patch.resume, patch.removes, patch.upserts, offer.root)

    @database_operation("repair replica")
    def _install_repair(
        self,
        previous: Resume,
        through: Resume,
        removes: Iterable[str],
        upserts: Iterable[Row[T]],
        root: str,
    ) -> None:
        """Recheck the receipt under the write lock, then apply and verify the patch.

        Concurrent edits can dirty other ranges after the proof was sent. Verify
        all dirty ranges before committing summaries, rows and the new receipt.
        ReplayError rolls the transaction back and requires replacement.
        """
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            if self.resume != previous or self._has_transfer():
                raise ReplayError("replica changed during repair")
            self._write(removes, upserts)
            try:
                summary = replica_index.inventory(self.db, None, self._strict_leaves)
            except ValueError as exc:
                raise ReplayError("invalid repair index") from exc
            if summary.root != root:
                raise ReplayError("repair root mismatch")
            replica_index.save(self.db, summary)
            if previous != through:
                self._save_progress(through)

    def _save_progress(self, progress: Cursor | Resume) -> None:
        self.db.execute(
            "INSERT OR REPLACE INTO progress VALUES(1,?)", (progress.model_dump_json(),)
        )

    def _stage(self, frame: Frame[T], resume: Resume | None) -> None:
        """Seal every snapshot before copying it. Only the final frame may replace the view."""
        chunk = frame.chunk
        token = frame.through.model_dump_json() if chunk else None
        expected = len(frame.upserts)
        if chunk is None or chunk.index == 0:
            self._discard()
        else:
            previous = self.db.execute(
                "SELECT expected FROM transfer WHERE snapshot=? AND next_index=? AND token=?",
                (chunk.snapshot, chunk.index, token),
            ).fetchone()
            if previous is None:
                raise ReplayError("snapshot chunk out of order or inconsistent")
            expected += previous[0]
        # Bound Python buffers and respect the connection's SQL parameter ceiling.
        batch_size = max(1, min(128, self.db.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER) // 5))
        indexed = chunk is not None or resume is not None
        for batch in batched(frame.upserts, batch_size):
            values = ",".join(["(?,?,?,?,?)"] * len(batch))
            self.db.execute(
                "INSERT INTO staged VALUES " + values,
                tuple(chain.from_iterable(self._staged(row, indexed=indexed) for row in batch)),
            )
        self.db.execute("DELETE FROM transfer")
        if frame.commit_cursor is not None:
            self.db.execute("DELETE FROM items")
            self.db.execute(
                "INSERT INTO items(key,payload,leaf_v1,prefix) SELECT key,payload,leaf_v1,prefix FROM staged"
            )
            self._seed(resume is not None, expected)
            self.db.execute("DELETE FROM staged")
            self._save_progress(resume or frame.through)
        else:
            assert chunk is not None
            self.db.execute(
                "INSERT INTO transfer VALUES(?,?,?,?)",
                (chunk.snapshot, chunk.index + 1, token, expected),
            )

    def _has_transfer(self) -> bool:
        """Read the transaction's marker so rollback also restores pending cleanup."""
        return self.db.execute("SELECT 1 FROM transfer").fetchone() is not None

    def _discard(self) -> None:
        self.db.execute("DELETE FROM transfer")
        self.db.execute("DELETE FROM staged")

    @database_operation("discard incomplete snapshot")
    def discard_staging(self) -> None:
        """Discard an unfinished snapshot while keeping the last committed rows and receipt.

        Call after interrupting a chunked transfer and before reconnecting. Calling
        this again is safe when no transfer is staged.

        Raises:
            StorageError: SQLite could not discard the staged rows.
        """
        with self.db:
            self._discard()

    @database_operation("clear replica")
    def clear(self) -> None:
        """Delete all local rows, staged changes, repair summaries and resume progress.

        Stop the old stream first. The open SQLite file remains usable, but a
        subsequent subscription needs a fresh snapshot. To abandon only an
        incomplete transfer, use discard_staging().

        Raises:
            StorageError: SQLite could not clear the replica.
        """
        with self.db:
            self.db.execute("DELETE FROM items")
            self.db.execute("DELETE FROM progress")
            replica_index.save(self.db, None)
            self._discard()

    def decode(self, payload: str) -> Row[T]:
        """Decode a stored row using the replica's declared model.

        Args:
            payload: Serialized JSON row.

        Returns:
            The validated row.
        """
        return self._contracts.row.model_validate_json(payload)

    def _decode_item(self, key: str, payload: str) -> Row[T]:
        row = self.decode(payload)
        if row.key != key:
            raise ReplayError("stored row key differs from replica key")
        return row

    @database_operation("read replica")
    def get(self, key: str) -> Row[T] | None:
        """Read a committed record without exposing staged snapshot rows.

        Args:
            key: Stable row identifier.

        Returns:
            The local row or None if the key is absent.
        """
        rec = self.db.execute("SELECT payload FROM items WHERE key=?", (key,)).fetchone()
        return self._decode_item(key, rec[0]) if rec else None
