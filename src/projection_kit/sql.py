"""Async PostgreSQL and MySQL. One dedicated, fenced writer per logical partition."""

import asyncio
import json
import logging
import ssl
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Iterable
from contextlib import AsyncExitStack, aclosing, asynccontextmanager
from dataclasses import dataclass
from functools import partial
from itertools import batched
from tempfile import TemporaryFile
from threading import Lock
from time import perf_counter, time_ns
from typing import BinaryIO
from uuid import uuid4

from pydantic import BaseModel

from . import _defaults
from ._recovery.metadata import MAX_VIEWS, tick
from ._sync import Visibility, finish, run_owned, visibility_key
from ._sync.history import history_record
from ._sync.identity import identity_hash
from .batch import Batch, Revisions, check_watermark, group_revisions, plan
from .engine import SnapshotProjection, _SnapshotPage
from .errors import StorageError, WriterUnavailable, _optional
from .models import Change, Chunk, Cursor, Frame, Observation, Row, Scope, _require_model
from .observability.logs import record
from .observability.signals import Operation, _duration, telemetry

with _optional(("postgresql", "mysql"), "sqlalchemy"):
    from sqlalchemy import (
        BigInteger,
        Column,
        LargeBinary,
        MetaData,
        String,
        Table,
        Text,
        delete,
        insert,
        inspect,
        select,
        text,
        update,
    )
    from sqlalchemy.dialects.mysql import LONGTEXT
    from sqlalchemy.exc import SQLAlchemyError
    from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine
    from sqlalchemy.pool import NullPool

__all__ = ["SqlProjection", "database", "install", "writer"]

logger = logging.getLogger(__name__)
schema = MetaData()
payload_type = Text().with_variant(LONGTEXT(), "mysql")
state = Table(
    "pk_state",
    schema,
    Column("space", String(64), primary_key=True),
    Column("generation", String(32), nullable=False),
    Column("epoch", BigInteger, nullable=False),
    Column("head", BigInteger, nullable=False),
    Column("mark", BigInteger, nullable=False),
    Column("repair_v1", Text),
)
_views = Table(
    "pk_repair_views",
    schema,
    Column("space", String(64), primary_key=True),
    Column("view_id", String(64), primary_key=True),
    Column("seq", BigInteger, nullable=False),
    Column("manifest", payload_type, nullable=False),
)
rows = Table(
    "pk_rows",
    schema,
    Column("space", String(64), primary_key=True),
    Column("identity_hash", String(64), primary_key=True),
    Column("revision", BigInteger, nullable=False),
    Column("payload", payload_type),
    Column("leaf_v1", LargeBinary(32)),
)
history = Table(
    "pk_log",
    schema,
    Column("space", String(64), primary_key=True),
    Column("seq", BigInteger, primary_key=True),
    Column("payload", payload_type, nullable=False),
    Column("checksum_v1", LargeBinary(32)),
)


def database(url: str, *, ca_file: str | None = None) -> AsyncEngine:
    """Create a dedicated engine so writer locks cannot leak through pooled sessions.

    Args:
        url: Direct PostgreSQL or MySQL writer URL.
        ca_file: Optional path to the certificate authority bundle.

    Returns:
        An unpooled async engine. The caller must await its dispose() method after all
        writers exit.

    Raises:
        ValueError: The URL does not use postgresql+psycopg or mysql+asyncmy.
        ModuleNotFoundError: The corresponding database extra is missing.
    """
    if not url.startswith(("postgresql+psycopg://", "mysql+asyncmy://")):
        raise ValueError("use postgresql+psycopg or mysql+asyncmy")
    options: dict[str, object] = {}
    if ca_file:
        if url.startswith("mysql"):
            options["ssl"] = ssl.create_default_context(cafile=ca_file)
        else:
            options.update(sslmode="verify-full", sslrootcert=ca_file)
    driver = "asyncmy" if url.startswith("mysql") else "psycopg"
    with _optional("mysql" if driver == "asyncmy" else "postgresql", driver):
        return create_async_engine(
            url,
            connect_args=options,
            poolclass=NullPool,
            isolation_level="REPEATABLE READ",
            hide_parameters=True,
        )


async def install(db: AsyncEngine) -> None:
    """Run once before starting workers. Use a separate migration identity if required.

    Args:
        db: Dedicated async engine with migration privileges.

    Raises:
        StorageError: Schema installation failed. Inspect the chained database error before
            starting a writer.
    """
    try:
        async with db.begin() as conn:
            await conn.run_sync(schema.create_all)
            fields = await conn.run_sync(lambda sync: inspect(sync).get_columns(state.name))
            if not any(col["name"] == "repair_v1" for col in fields):
                await conn.execute(text("ALTER TABLE pk_state ADD COLUMN repair_v1 TEXT"))
            kind = "BYTEA" if conn.dialect.name == "postgresql" else "BLOB"
            columns = await conn.run_sync(
                lambda sync: inspect(sync).get_multi_columns(filter_names=[rows.name, history.name])
            )
            for table, field in ((rows, "leaf_v1"), (history, "checksum_v1")):
                if not any(column["name"] == field for column in columns[None, table.name]):
                    await conn.execute(text(f"ALTER TABLE {table.name} ADD COLUMN {field} {kind}"))
    except SQLAlchemyError as exc:
        raise StorageError("database schema installation failed") from exc


async def _acquire(conn: AsyncConnection, space: str, wait: bool) -> int:
    postgres = conn.dialect.name == "postgresql"
    lock = text(
        "SELECT pg_try_advisory_lock(hashtextextended(:space,981723))"
        if postgres
        else "SELECT GET_LOCK(:space,0)"
    )
    while True:
        async with conn.begin():
            acquired = await conn.scalar(lock, {"space": space})
            if acquired:
                return int(
                    (
                        await conn.execute(
                            text(
                                "SELECT pg_backend_pid()" if postgres else "SELECT CONNECTION_ID()"
                            )
                        )
                    ).scalar_one()
                )
        if not wait:
            raise WriterUnavailable("partition already owned")
        await asyncio.sleep(_defaults.OWNER_RETRY_SECONDS)


@dataclass(frozen=True, slots=True)
class _Lease:
    connection: AsyncConnection
    space: str
    session: int
    generation: str
    epoch: int
    head: int
    mark: int


@asynccontextmanager
async def writer[T: BaseModel](
    model: type[T],
    db: AsyncEngine,
    partition: str,
    *,
    capacity: int = _defaults.CAPACITY,
    retention: int = _defaults.RETENTION,
    chunk_size: int = _defaults.CHUNK_SIZE,
    wait: bool = False,
    snapshot_limit: int = _defaults.SNAPSHOT_LIMIT,
    snapshot_bytes: int = _defaults.SNAPSHOT_BYTES,
) -> AsyncIterator["SqlProjection[T]"]:
    """With wait=True, take over automatically when the current session exits.

    Args:
        model: Pydantic model for published records.
        db: Unpooled engine created by database().
        partition: Stable writer and storage namespace.
        wait: Wait for an existing owner to exit.
        capacity: In-memory replay entries.
        retention: Committed changes retained in SQL.
        chunk_size: Rows per snapshot chunk.
        snapshot_limit: Maximum concurrent SQL snapshot builds.
        snapshot_bytes: Maximum bytes per temporary snapshot file.

    Yields:
        The sole active writer for the partition until context exit or ownership loss.

    Raises:
        TypeError: The row model is not a concrete Pydantic class.
        ValueError: The partition, engine or resource limits are invalid.
        WriterUnavailable: Another session owns the partition and wait is false.
        StorageError: The database session failed.
    """
    _require_model(model)
    if not partition.strip():
        raise ValueError("a nonblank partition is required")
    _defaults.positive_int("capacity", capacity)
    _defaults.positive_int("retention", retention)
    _defaults.positive_int("chunk_size", chunk_size)
    _defaults.positive_int("snapshot_limit", snapshot_limit)
    _defaults.positive_int("snapshot_bytes", snapshot_bytes)
    if not isinstance(db.pool, NullPool) or db.dialect.name not in ("postgresql", "mysql"):
        raise ValueError("use a dedicated unpooled PostgreSQL or MySQL engine")
    space = identity_hash(partition)
    async with AsyncExitStack() as stack:
        try:
            conn = await stack.enter_async_context(db.connect())
            session = await _acquire(conn, space, wait)
            async with conn.begin():
                rec = (
                    await conn.execute(
                        select(state).where(state.c.space == space).with_for_update()
                    )
                ).one_or_none()
                if rec is None:
                    generation, epoch, head, mark = uuid4().hex, 1, 0, 0
                    await conn.execute(
                        insert(state).values(
                            space=space, generation=generation, epoch=epoch, head=head, mark=mark
                        )
                    )
                else:
                    generation, epoch, head, mark = (
                        rec.generation,
                        rec.epoch + 1,
                        rec.head,
                        rec.mark,
                    )
                    await conn.execute(
                        update(state).where(state.c.space == space).values(epoch=epoch)
                    )
            telemetry().count("writer_acquisitions", kind="first" if epoch == 1 else "reacquired")
            record(
                logger, logging.INFO, "writer.acquired", "Acquired writer", epoch=epoch, head=head
            )
            lease = _Lease(conn, space, session, generation, epoch, head, mark)
        except SQLAlchemyError as exc:
            raise StorageError("database session failed") from exc
        owner = SqlProjection(
            model, lease, capacity, retention, chunk_size, snapshot_limit, snapshot_bytes
        )
        stack.callback(owner._retire)
        yield owner


class _Snapshot:
    """One private spool with independent byte offsets for each attached reader."""

    def __init__(self) -> None:
        self.file = TemporaryFile("w+b")
        self.id = uuid4().hex
        self.build: asyncio.Task[tuple[int, int]]
        self.readers = 0
        self.on_close: set[Callable[[str], None]] = set()
        self._lock = Lock()

    def close(self) -> None:
        """Drop registered channel fragments even if the file fails to close."""
        try:
            self.file.close()
        finally:
            for evict in self.on_close:
                evict(self.id)
            self.on_close.clear()

    def readline(self, offset: int) -> bytes:
        """Keep seek and read together across worker threads, including on Windows."""
        with self._lock:
            self.file.seek(offset)
            return self.file.readline()


class SqlProjection[T: BaseModel](SnapshotProjection[T]):
    """Use writer() to acquire this projection. A lost session must be replaced.

    Args:
        model: Published row model.
        lease: Internal writer session acquired by writer().
        capacity: In-memory replay entries.
        retention: Committed changes retained in SQL.
        chunk_size: Rows per snapshot chunk.
        snapshot_limit: Maximum concurrent SQL snapshot builds.
        snapshot_bytes: Maximum bytes per temporary snapshot file.

    Raises:
        TypeError: The row model is not a concrete Pydantic class.
        ValueError: Replay capacity is invalid or the snapshot limit is negative.
            Use writer() to validate all limits before acquiring a session.
    """

    def __init__(
        self,
        model: type[T],
        lease: _Lease,
        capacity: int,
        retention: int,
        chunk_size: int,
        snapshot_limit: int,
        snapshot_bytes: int = _defaults.SNAPSHOT_BYTES,
    ):
        super().__init__(model, lease.generation, lease.head, capacity)
        self._repair_db = self
        self._db = lease.connection
        self._space = lease.space
        self.session_id = lease.session
        self._epoch = lease.epoch
        self._mark = lease.mark
        self._retention = retention
        self._size = chunk_size
        self._lock = asyncio.Lock()
        self._reader_lock = asyncio.Lock()
        self._requested = self._validated = 0
        self._builds = asyncio.Semaphore(snapshot_limit)
        self._snapshot_bytes = snapshot_bytes
        # One additional spool lets a new scope or head proceed past a paused reader.
        self._slots = snapshot_limit + 1
        self._snapshots: dict[tuple[Visibility, int], _Snapshot] = {}
        self._available = asyncio.Event()

    @property
    def watermark(self) -> int:
        """Return the committed source position."""
        return self._mark

    def ensure_active(self) -> None:
        """Check that this writer can still serve requests.

        Raises:
            WriterUnavailable: The lease retired or disconnected. Acquire a new writer session.
        """
        super().ensure_active()
        if self._db.closed or self._db.invalidated:
            self._lose_owner()
            raise WriterUnavailable("writer session closed")

    def _lose_owner(self) -> None:
        if not self._retired:
            self._retire()
            telemetry().count("writer_losses")

    async def _validate_read(self) -> None:
        """Share a lease check only with requests queued before its SELECT."""
        self.ensure_active()
        self._requested += 1
        request = self._requested
        async with self._reader_lock:
            self.ensure_active()
            if request > self._validated:
                through = self._requested
                async with self._pinned_read():
                    pass
                self._validated = through

    async def commit(self, batch: Iterable[Observation[T]], mark: int | None = None) -> int:
        """Check the lease, session and head in the transaction that writes the batch.

        Publish only after commit. Retire the writer on cancellation or an uncertain
        transaction outcome so another write cannot use a stale head.

        Args:
            batch: Observations to apply together.
            mark: Optional monotonic source watermark.

        Returns:
            Count of changed rows. A watermark-only commit or identical retry returns zero.

        Raises:
            RevisionConflict: Observations disagree at the same key and revision.
            WriterUnavailable: Ownership was lost or the transaction outcome is uncertain.
                Reopen the writer before retrying.
        """
        started_ns = time_ns()
        with telemetry().operation(Operation.COMMIT):
            count, observations = group_revisions(batch)
            async with self._lock:
                self.ensure_active()
                check_watermark(mark, self._mark)
                db, space, head = self._db, self._space, self.head
                try:
                    async with db.begin():
                        session = text(
                            "pg_backend_pid()"
                            if db.dialect.name == "postgresql"
                            else "CONNECTION_ID()"
                        )
                        current = (
                            await db.execute(
                                select(
                                    state.c.epoch, state.c.head, session, state.c.repair_v1
                                ).where(state.c.space == space)
                            )
                        ).one()
                        if tuple(current[:3]) != (self._epoch, head, self.session_id):
                            raise WriterUnavailable("stale partition owner or head")
                        if not observations and mark is None:
                            return 0
                        pending = await self._plan(observations, head)
                        pruned = await self._persist(pending, head, mark, current[3])
                except (asyncio.CancelledError, SQLAlchemyError, WriterUnavailable) as exc:
                    self._lose_owner()
                    await db.close()
                    if isinstance(exc, (asyncio.CancelledError, WriterUnavailable)):
                        raise
                    raise WriterUnavailable("writer transaction interrupted") from exc
                pending.recorded(
                    count,
                    bool(pending.changes) or (mark is not None and mark != self._mark),
                    pruned,
                )
                if mark is not None:
                    self._mark = mark
                return self._publish_committed(pending.changes, started_ns)

    async def _inventory(self) -> dict[str, Row[T]]:
        async with self._reader_transaction() as db:
            payloads = await db.scalars(
                select(rows.c.payload).where(
                    rows.c.space == self._space, rows.c.payload.is_not(None)
                )
            )
            current = map(self.contracts.row.model_validate_json, payloads)
            return {row.key: row for row in current}

    async def _plan(self, observations: Revisions[T], head: int) -> Batch[T]:
        db, space = self._db, self._space
        keys = {identity_hash(key): key for key in observations}
        stored = {}
        for group in batched(keys, 500):
            existing = await db.execute(
                select(rows.c.identity_hash, rows.c.revision, rows.c.payload).where(
                    rows.c.space == space, rows.c.identity_hash.in_(group)
                )
            )
            stored.update({keys[r.identity_hash]: (r.revision, r.payload) for r in existing})
        return plan(self.contracts, head, observations, stored)

    async def _persist(
        self, pending: Batch[T], head: int, mark: int | None, clocks: str | None
    ) -> int:
        """Write the planned batch and prune history inside the caller's transaction.

        Keep row changes, history, recovery metadata and progress atomic. Return
        the pruning count without notifying readers before commit."""
        pruned = 0
        db, space = self._db, self._space
        if pending.writes:
            values = [
                {
                    "space": space,
                    "identity_hash": identity_hash(k),
                    "revision": rev,
                    "payload": data,
                    "leaf": leaf,
                }
                for k, rev, data, leaf in pending.writes
            ]
            suffix = (
                "ON CONFLICT(space,identity_hash) DO UPDATE SET revision=excluded.revision,payload=excluded.payload,leaf_v1=excluded.leaf_v1"
                if db.dialect.name == "postgresql"
                else "AS incoming ON DUPLICATE KEY UPDATE revision=incoming.revision,payload=incoming.payload,leaf_v1=incoming.leaf_v1"
            )
            await db.execute(
                text(
                    "INSERT INTO pk_rows(space,identity_hash,revision,payload,leaf_v1) VALUES (:space,:identity_hash,:revision,:payload,:leaf) "
                    + suffix
                ),
                values,
            )
        changes = pending.changes
        if changes:
            await db.execute(
                insert(history),
                [
                    {
                        "space": space,
                        "seq": seq,
                        "payload": payload,
                        "checksum_v1": checksum,
                    }
                    for seq, payload, checksum in (
                        history_record(self.generation, c) for c in changes
                    )
                ],
            )
            if head + len(changes) > self._retention:
                deleted = await db.execute(
                    delete(history).where(
                        history.c.space == space,
                        history.c.seq <= head + len(changes) - self._retention,
                    )
                )
                pruned = max(0, deleted.rowcount)
        if changes or (mark is not None and mark != self._mark):
            statement = (
                update(state)
                .where(
                    state.c.space == space,
                    state.c.epoch == self._epoch,
                    state.c.head == head,
                )
                .values(mark=self._mark if mark is None else mark)
            )
            if changes:
                statement = statement.values(
                    head=head + len(changes),
                    repair_v1=tick(clocks, head, changes),
                )
            result = await db.execute(statement)
            if result.rowcount != 1:
                raise WriterUnavailable("lost writer fence")

        return pruned

    async def _check_owner(self, db: AsyncConnection) -> None:
        self.ensure_active()
        current = (
            await db.execute(
                select(state.c.epoch, state.c.head).where(state.c.space == self._space)
            )
        ).one_or_none()
        if current is None or tuple(current) != (self._epoch, self.head):
            self._lose_owner()
            raise WriterUnavailable("partition owner changed")

    @asynccontextmanager
    async def _pinned_read(self) -> AsyncIterator[tuple[AsyncConnection, int]]:
        """Pin the first consistent SELECT with publication, then let commits proceed."""
        try:
            async with self._db.engine.connect() as db:
                await db.execution_options(isolation_level="REPEATABLE READ")
                async with db.begin():
                    async with self._lock:
                        await self._check_owner(db)
                        head = self.head
                    yield db, head
        except SQLAlchemyError as exc:
            raise StorageError("isolated reader transaction failed") from exc

    @asynccontextmanager
    async def _reader_transaction(self) -> AsyncIterator[AsyncConnection]:
        """Serialize journal and recovery work separately from parallel snapshots."""
        async with self._reader_lock, self._pinned_read() as (db, _):
            yield db

    async def _save_view(self, key: str, seq: int, payload: str) -> None:
        async with self._reader_lock, self._pinned_read() as (db, head):
            partition = _views.c.space == self._space
            match = _views.c.view_id == key
            existing = (
                await db.execute(select(_views.c.seq, _views.c.manifest).where(partition, match))
            ).first()
            if existing:
                # Only a sequence within the fenced journal can supersede this save.
                if (
                    existing.seq > head
                    or existing.seq < seq
                    or (existing.seq == seq and existing.manifest != payload)
                ):
                    await db.execute(
                        update(_views).where(partition, match).values(seq=seq, manifest=payload)
                    )
                return
            overflow = (
                await db.scalars(
                    select(_views.c.view_id)
                    .where(partition)
                    .order_by(_views.c.seq.desc(), _views.c.view_id)
                    .limit(1)
                    .offset(MAX_VIEWS - 1)
                )
            ).first()
            if overflow:
                await db.execute(delete(_views).where(partition, _views.c.view_id == overflow))
            await db.execute(
                insert(_views).values(space=self._space, view_id=key, seq=seq, manifest=payload)
            )

    async def _load_view(self, key: str) -> tuple[str, str] | None:
        async with self._reader_transaction() as db:
            row = (
                await db.execute(
                    select(_views.c.manifest, state.c.repair_v1)
                    .join_from(_views, state, _views.c.space == state.c.space)
                    .where(
                        _views.c.space == self._space,
                        _views.c.view_id == key,
                        state.c.epoch == self._epoch,
                    )
                )
            ).first()
            return (row[0], row[1]) if row and row[1] else None

    async def _branch_rows(self, prefix: str, limit: int) -> list[str]:
        async with self._reader_transaction() as db:
            return list(
                await db.scalars(
                    select(rows.c.payload)
                    .where(
                        rows.c.space == self._space,
                        rows.c.identity_hash.between(prefix + "0" * 62, prefix + "f" * 62),
                        rows.c.payload.is_not(None),
                    )
                    .limit(limit)
                )
            )

    def _expired(self, seq: int) -> bool:
        return seq < self._ring.floor and self.head - seq > self._retention

    async def _journal_range(self, start: int, end: int) -> list[Change[T]] | None:
        if end - start > self._retention:
            return None
        async with self._reader_transaction() as db:
            records = await db.execute(
                select(history.c.payload, history.c.checksum_v1)
                .where(history.c.space == self._space, history.c.seq > start, history.c.seq <= end)
                .order_by(history.c.seq)
            )
        return self.contracts.history(records.tuples(), start, end, self.generation)

    async def catchup(self, scope: Scope, cursor: Cursor | None = None) -> AsyncGenerator[Frame[T]]:
        """Yield replay frames or a replacement snapshot.

        Args:
            scope: Current authorized grants.
            cursor: Last committed reader position, or None on bootstrap.

        Yields:
            Ordered deltas through the captured head, or a replacement snapshot when history
            cannot serve the cursor. Commit the cursor only after the final chunk.

        Raises:
            WriterUnavailable: The writer no longer owns this partition.
            StorageError: Snapshot storage or a database read failed. Keep the previous
                committed cursor.
        """
        self.ensure_active()
        if cursor and cursor.binding == self.binding(scope) and cursor.seq <= self.head:
            end = Cursor(binding=cursor.binding, seq=self.head)
            with telemetry().operation(Operation.REPLAY):
                source, changes = await self._history(cursor.seq, end.seq)
                if changes is not None:
                    if source == "ring":
                        await self._validate_read()
                    telemetry().count("replay", source=source)
            if changes is not None:
                start = cursor.seq
                if not changes:
                    self.ensure_active()
                    yield self._delta(scope, start, end, [])
                for group in batched(changes, self._size):
                    self.ensure_active()
                    through = Cursor(binding=end.binding, seq=group[-1].seq)
                    yield self._delta(scope, start, through, group)
                    start = through.seq
                return
        async with aclosing(self._snapshot_pages(scope, initial=cursor is None)) as pages:
            async for page in pages:
                yield page.frame
                del page

    def _retire(self) -> None:
        super()._retire()
        self._available.set()

    @asynccontextmanager
    async def _acquire_snapshot(self, scope: Scope) -> AsyncIterator[_Snapshot]:
        """Join an exact visible head. Only the last reader cancels an unfinished build.

        Registry changes never suspend on the writer loop. Recheck the head after
        admission waits. A newly pinned head may be newer than the requested one,
        but a request can never join a build that predates its observed head.
        """
        while True:
            self.ensure_active()
            key = (visibility_key(scope), self.head)
            current = self._snapshots.get(key)
            joining = current is not None
            if current is not None:
                break
            if self._slots:
                current = _Snapshot()
                current.build = asyncio.create_task(self._materialize(scope, current.file))
                self._slots -= 1
                self._snapshots[key] = current
                self._available.set()
                break
            self._available.clear()
            await self._available.wait()

        current.readers += 1
        try:
            if joining:
                await self._validate_read()
            yield current
        finally:
            current.readers -= 1
            if not current.readers:
                del self._snapshots[key]
                try:
                    if not current.build.done():
                        current.build.cancel()
                        await finish(asyncio.gather(current.build, return_exceptions=True))
                    elif not current.build.cancelled():
                        current.build.exception()
                finally:
                    try:
                        current.close()
                    finally:
                        self._slots += 1
                        self._available.set()

    def _decode_page(self, end: Cursor, chunk: Chunk, data: bytes) -> Frame[T]:
        """Use the same typed validation for direct reads, index seeds and SSE misses."""
        return self._snapshot_frame(
            end,
            (self.contracts.row.model_validate_json(row) for row in data.split(b"\x1e") if row),
            chunk=chunk,
        )

    async def _snapshot_pages(
        self, scope: Scope, *, initial: bool = True
    ) -> AsyncGenerator[_SnapshotPage[T]]:
        """Read immutable bytes at independent offsets. No model crosses readers."""
        telemetry().count("replay", source="initial" if initial else "snapshot")
        binding = self.binding(scope)
        try:
            started = perf_counter()
            async with self._acquire_snapshot(scope) as shared:
                telemetry().seconds("snapshot_admission", perf_counter() - started)
                head, size = await asyncio.shield(shared.build)
                end = Cursor(binding=binding, seq=head)
                offset = index = 0
                while True:
                    page = await run_owned(shared.readline, offset)
                    offset += len(page)
                    if offset > size or (size and not page.endswith(b"\n")):
                        raise StorageError("incomplete snapshot spool")
                    self.ensure_active()
                    chunk = Chunk(snapshot=shared.id, index=index, final=offset == size)
                    yield _SnapshotPage(
                        end, chunk, partial(self._decode_page, end, chunk, page), shared.on_close
                    )
                    del page
                    if offset == size:
                        break
                    index += 1
        except OSError as exc:
            raise StorageError("cannot read snapshot") from exc

    async def _materialize(self, scope: Scope, spool: BinaryIO) -> tuple[int, int]:
        """Pin, bound and finish the SQL read before making any chunk available."""
        condition = (
            "(CAST(payload AS jsonb)->'topics') ?| CAST(:topics AS text[])"
            if self._db.dialect.name == "postgresql"
            else "JSON_OVERLAPS(JSON_EXTRACT(payload,'$.topics'), CAST(:topics AS JSON))"
        )
        topics = sorted(scope.topics)
        params = {
            "space": self._space,
            "topics": topics if self._db.dialect.name == "postgresql" else json.dumps(topics),
        }
        stmt = text(
            "SELECT payload FROM pk_rows WHERE space=:space AND payload IS NOT NULL AND "
            + condition
            + " ORDER BY identity_hash"
        )
        size = 0
        try:
            async with self._builds:
                with _duration("snapshot_build"):
                    async with self._pinned_read() as (db, head):
                        async with db.stream(stmt, params) as stream:
                            async for group in stream.partitions(self._size):
                                # JSON escapes control characters, including record separators.
                                data = b"\x1e".join(row[0].encode() for row in group) + b"\n"
                                size += len(data)
                                if size > self._snapshot_bytes:
                                    raise StorageError("snapshot exceeds snapshot_bytes")
                                await run_owned(spool.write, data)
                        await run_owned(spool.flush)
                        return head, size
        except (SQLAlchemyError, OSError) as exc:
            raise StorageError("cannot materialize snapshot") from exc
