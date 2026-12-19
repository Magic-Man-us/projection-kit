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
            lease = Lease(conn, space, session, generation, epoch, head, mark)
        except SQLAlchemyError as exc:
            raise StorageError("database session failed") from exc
        yield lease
