"""PostgreSQL and MySQL schema installation and exclusive writer sessions."""

import asyncio
import logging
import ssl
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass
from uuid import uuid4

from ..configuration import defaults
from ..contracts.errors import StorageError, WriterUnavailable, optional_dependency
from ..contracts.identity import identity_hash
from ..observability.logs import record
from ..observability.signals import telemetry

with optional_dependency(("postgresql", "mysql"), "sqlalchemy"):
    from sqlalchemy import (
        BigInteger,
        Column,
        Connection,
        LargeBinary,
        MetaData,
        String,
        Table,
        Text,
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

__all__ = ["database", "install"]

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
views = Table(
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
    with optional_dependency("mysql" if driver == "asyncmy" else "postgresql", driver):
        return create_async_engine(
            url,
            connect_args=options,
            poolclass=NullPool,
            isolation_level="REPEATABLE READ",
            hide_parameters=True,
        )


def _check_schema(conn: Connection, *, initialize: bool = False) -> None:
    """Check the whole journal before issuing DDL or advancing a writer epoch.

    MySQL may commit DDL independently. Never fill gaps in a partial installation
    because missing tables can belong to a journal with committed progress.
    """
    inspector = inspect(conn)
    names = list(schema.tables)
    fields = inspector.get_multi_columns(filter_names=names)
    if not fields:
        if initialize:
            schema.create_all(conn)
            return
        raise StorageError("Missing projection tables. Run install() before opening a writer.")
    keys = inspector.get_multi_pk_constraint(filter_names=names)
    for name, table in schema.tables.items():
        columns = fields.get((None, name), [])
        key = keys.get((None, name))
        if (
            key is None
            or key["constrained_columns"] != table.primary_key.columns.keys()
            or {col["name"] for col in columns} != set(table.columns.keys())
            or any(
                col["nullable"] != table.c[col["name"]].nullable
                or col["type"].python_type is not table.c[col["name"]].type.python_type
                for col in columns
            )
        ):
            raise StorageError(
                f"Unsupported database schema for {name}. Migrate offline or use a new database."
            )


async def install(db: AsyncEngine) -> None:
    """Create new projection tables or verify the current layout without changing it.

    Args:
        db: Dedicated async engine with schema creation privileges.

    Raises:
        StorageError: Installation failed or the existing schema is incomplete or
            incompatible. Migrate existing data offline before starting a writer.
    """
    try:
        async with db.begin() as conn:
            await conn.run_sync(_check_schema, initialize=True)
    except SQLAlchemyError as exc:
        raise StorageError("database schema installation failed") from exc


async def _lock_session(conn: AsyncConnection, space: str, wait: bool) -> int:
    """Return the session ID while holding its partition lock across transactions."""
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
        await asyncio.sleep(defaults.OWNER_RETRY_SECONDS)


async def _unlock_session(conn: AsyncConnection, space: str) -> None:
    """Wait for the server to unlock a retired writer before closing its socket."""
    if conn.closed or conn.invalidated or conn.in_transaction():
        return
    unlock = text(
        "SELECT pg_advisory_unlock(hashtextextended(:space,981723))"
        if conn.dialect.name == "postgresql"
        else "SELECT RELEASE_LOCK(:space)"
    )
    try:
        await conn.scalar(unlock, {"space": space})
    except SQLAlchemyError:
        # A lost session releases its lock on disconnect. The exit stack still
        # closes the unpooled connection and preserves the caller's exception.
        record(logger, logging.WARNING, "writer.unlock_failed", "Closing writer session")


@dataclass(frozen=True, slots=True)
class Lease:
    """Committed partition position and fencing token bound to one connection."""

    connection: AsyncConnection
    space: str
    session: int
    generation: str
    epoch: int
    head: int
    mark: int


@asynccontextmanager
async def acquire_lease(db: AsyncEngine, partition: str, *, wait: bool) -> AsyncIterator[Lease]:
    """Keep the session lock until the caller has retired the writer.

    Advance the durable epoch before returning the lease. Translate driver
    errors only during acquisition so errors from the caller retain their type.
    """
    if not isinstance(db.pool, NullPool) or db.dialect.name not in ("postgresql", "mysql"):
        raise ValueError("use a dedicated unpooled PostgreSQL or MySQL engine")
    space = identity_hash(partition)
    async with AsyncExitStack() as stack:
        try:
            conn = await stack.enter_async_context(db.connect())
            session = await _lock_session(conn, space, wait)
            stack.push_async_callback(_unlock_session, conn, space)
            async with conn.begin():
                await conn.run_sync(_check_schema)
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
            telemetry()._count("writer_acquisitions", kind="first" if epoch == 1 else "reacquired")
            record(
                logger, logging.INFO, "writer.acquired", "Acquired writer", epoch=epoch, head=head
            )
            lease = Lease(conn, space, session, generation, epoch, head, mark)
        except SQLAlchemyError as exc:
            raise StorageError("database session failed") from exc
        yield lease
