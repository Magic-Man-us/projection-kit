"""Independent SQL producers reserve positions in commit order."""

import asyncio
import os
from pathlib import Path
from uuid import uuid4

import pytest
from pydantic import BaseModel
from sqlalchemy import (
    JSON,
    BigInteger,
    Column,
    Connection,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    create_engine,
    true,
)
from sqlalchemy.ext.asyncio import create_async_engine

from projection_kit.contracts.errors import StorageError
from projection_kit.ingestion.inventory import (
    DatabaseSource,
    InventoryColumns,
    reserve_revisions,
    revision_counters,
)

pytestmark = pytest.mark.integration


class Record(BaseModel):
    status: str


def install(db: Connection, key: str) -> None:
    revision_counters.create(db, checkfirst=True)
    db.execute(revision_counters.insert().values(partition_key=key, position=0))


def test_sqlite_rollback_and_missing_partition(tmp_path: Path) -> None:
    db = create_engine(f"sqlite:///{tmp_path}/source.db")
    try:
        with db.begin() as conn:
            install(conn, "a")
        with db.connect() as conn:
            with pytest.raises(ValueError):
                reserve_revisions(conn, "a")
            with pytest.raises(StorageError), conn.begin():
                reserve_revisions(conn, "missing")
            with conn.begin() as tx:
                assert reserve_revisions(conn, "a", 2) == range(1, 3)
                tx.rollback()
            with conn.begin():
                assert reserve_revisions(conn, "a") == range(1, 2)
    finally:
        db.dispose()


def test_sqlite_reads_scoped_page(tmp_path: Path) -> None:
    builds = Table(
        "builds",
        MetaData(),
        Column("id", Integer),
        Column("tenant", String(8)),
        Column("revision", BigInteger, primary_key=True),
        Column("body", JSON(none_as_null=True), nullable=True),
    )
    c = builds.c
    columns = InventoryColumns(key=c.id, revision=c.revision, value=c.body)

    async def check() -> None:
        db = create_async_engine(f"sqlite+aiosqlite:///{tmp_path}/source.db")
        try:
            async with db.begin() as conn:
                await conn.run_sync(builds.create)
                await conn.execute(
                    builds.insert(),
                    [
                        {"id": 7, "tenant": "a", "revision": 1, "body": {"status": "ok"}},
                        {"id": 8, "tenant": "b", "revision": 2, "body": {"status": "leak"}},
                        {"id": 9, "tenant": "a", "revision": 3, "body": None},
                        {"id": 7, "tenant": "a", "revision": 4, "body": {"status": "done"}},
                    ],
                )
            async with db.connect() as reader:
                # A predicate on an unrelated table would silently add a cross join.
                other = builds.alias("other")
                with pytest.raises(ValueError, match="single source"):
                    DatabaseSource(Record, reader, columns, other.c.tenant == "a")
                source = DatabaseSource(Record, reader, columns, c.tenant == "a' OR '1'='1")
                assert await source.read_after(0, 10) == ()
                source = DatabaseSource(Record, reader, columns, c.tenant == "a")
                with pytest.raises(ValueError, match="positive"):
                    await source.read_after(0, -1)
                page = await source.read_after(0, 2)
                assert [(r.key, r.revision, r.value) for r in page] == [
                    ("7", 1, Record(status="ok")),
                    ("9", 3, None),
                ]
                rest = await source.read_after(3, 2)
                assert [(r.key, r.value) for r in rest] == [("7", Record(status="done"))]
                assert not reader.in_transaction()
        finally:
            await db.dispose()

    asyncio.run(check())


@pytest.mark.database
@pytest.mark.parametrize("variable", ["PG_TEST_URL", "MYSQL_TEST_URL"])
def test_sql_producers(variable: str) -> None:
    url = os.getenv(variable)
    if not url:
        pytest.skip("requires disposable server")

    async def check(url: str) -> None:
        db = create_async_engine(url, isolation_level="READ COMMITTED")
        key = uuid4().hex
        started = asyncio.Event()
        table = "source_" + key

        source_table = Table(
            table,
            MetaData(),
            Column("id", String(8)),
            Column("revision", BigInteger, primary_key=True),
            Column("body", Text),
        )
        c = source_table.c
        columns = InventoryColumns(key=c.id, revision=c.revision, value=c.body)

        async def second_writer() -> None:
            async with db.begin() as other:
                started.set()
                positions = await other.run_sync(reserve_revisions, key, 2)
                assert positions == range(2, 4)
                await other.execute(
                    source_table.insert(),
                    [
                        {"id": name, "revision": pos, "body": None}
                        for name, pos in zip(("b", "c"), positions, strict=True)
                    ],
                )

        try:
            async with db.begin() as conn:
                await conn.run_sync(install, key)
                await conn.run_sync(source_table.create)
            async with asyncio.timeout(10), asyncio.TaskGroup() as tasks:
                async with db.begin() as first:
                    assert await first.run_sync(reserve_revisions, key) == range(1, 2)
                    other = tasks.create_task(second_writer())
                    await started.wait()
                    await first.execute(
                        source_table.insert(),
                        {"id": "a", "revision": 1, "body": '{"status":"ok"}'},
                    )
                    async with db.connect() as reader:
                        source = DatabaseSource(Record, reader, columns, true())
                        assert await source.read_after(0, 3) == ()
                    assert not other.done()
            async with db.connect() as reader:
                source = DatabaseSource(Record, reader, columns, true())
                page = await source.read_after(0, 2)
                assert [(r.key, r.value) for r in page] == [("a", Record(status="ok")), ("b", None)]
                assert (await source.read_after(2, 2))[0].key == "c"
            async with db.begin() as conn:
                limit = 2**63 - 1
                await conn.execute(
                    revision_counters.update()
                    .where(revision_counters.c.partition_key == key)
                    .values(position=limit - 1)
                )
                with pytest.raises(StorageError, match="exhausted"):
                    await conn.run_sync(reserve_revisions, key, 2)
                assert list(await conn.run_sync(reserve_revisions, key)) == [limit]
                with pytest.raises(StorageError, match="exhausted"):
                    await conn.run_sync(reserve_revisions, key)
        finally:
            await db.dispose()

    asyncio.run(check(url))


@pytest.mark.parametrize(
    "variable",
    [
        None,
        pytest.param("PG_TEST_URL", marks=pytest.mark.database),
        pytest.param("MYSQL_TEST_URL", marks=pytest.mark.database),
    ],
)
def test_only_sql_null_deletes_a_record(variable: str | None) -> None:
    from projection_kit import Row, Scope, open_projection
    from projection_kit.ingestion.feed import ChangeFeed

    async def check(url: str) -> None:
        db = create_async_engine(url)
        table = Table(
            "source_" + uuid4().hex,
            MetaData(),
            Column("id", String(8), primary_key=True),
            Column("revision", BigInteger),
            Column("body", JSON(none_as_null=True)),
        )
        c = table.c
        topics = frozenset({"ci"})
        scope = Scope(reader="reader", topics=topics, policy_version="1")
        try:
            async with db.begin() as conn:
                await conn.run_sync(table.create)
                await conn.execute(table.insert().values(id="a", revision=1, body={"status": "ok"}))
            async with db.connect() as reader, open_projection(Record) as writer:
                source = DatabaseSource(
                    Record, reader, InventoryColumns(c.id, c.revision, c.body), true()
                )
                feed = ChangeFeed(
                    writer,
                    source,
                    lambda key, value: Row[Record](key=key, value=value, topics=topics),
                )
                assert await feed.drain() == 1
                initial = await writer.collect(scope)
                async with db.begin() as conn:
                    await conn.execute(table.update().values(revision=2, body=JSON.NULL))
                with pytest.raises(ValueError, match="JSON null"):
                    await feed.drain()
                assert writer.watermark == 1 and await writer.collect(scope) == initial
                async with db.begin() as conn:
                    await conn.execute(table.update().values(body='{"status":"double encoded"}'))
                with pytest.raises(ValueError):
                    await feed.drain()
                assert writer.watermark == 1 and await writer.collect(scope) == initial
                async with db.begin() as conn:
                    await conn.execute(table.update().values(body=None))
                assert await feed.drain() == 1
                assert writer.watermark == 2
                assert (await writer.collect(scope, initial.through)).removes == ("a",)
        finally:
            await db.dispose()

    url = os.getenv(variable) if variable else "sqlite+aiosqlite://"
    if not url:
        pytest.skip("requires disposable server")
    asyncio.run(check(url))


def test_autocommit_cannot_reserve_positions() -> None:
    db = create_engine("sqlite://", isolation_level="AUTOCOMMIT")
    try:
        with db.begin() as conn:
            install(conn, "a")
            with pytest.raises(ValueError, match="autocommit"):
                reserve_revisions(conn, "a")
            assert (
                conn.scalar(
                    revision_counters.select().with_only_columns(revision_counters.c.position)
                )
                == 0
            )
    finally:
        db.dispose()


def test_revision_counter_limits_and_corruption() -> None:
    from projection_kit.ingestion.inventory import advance_counter

    limit = 2**63 - 1
    db = create_engine("sqlite://")
    try:
        with db.begin() as conn:
            install(conn, "near")
            conn.execute(revision_counters.update().values(position=limit - 1))
            with pytest.raises(StorageError, match="exhausted"):
                reserve_revisions(conn, "near", 2)
            assert list(reserve_revisions(conn, "near")) == [limit]
            for _ in range(2):
                with pytest.raises(StorageError, match="exhausted"):
                    reserve_revisions(conn, "near")
            assert advance_counter(conn, "near", 0) == limit
            with pytest.raises(ValueError):
                reserve_revisions(conn, "near", limit + 1)
            for value in (-1, 1.5, "invalid"):
                conn.execute(revision_counters.update().values(position=value))
                with pytest.raises(StorageError, match="invalid"):
                    reserve_revisions(conn, "near")
                assert (
                    conn.exec_driver_sql("SELECT position FROM pk_revision_counters").scalar_one()
                    == value
                )
    finally:
        db.dispose()
