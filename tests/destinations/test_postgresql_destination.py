import asyncio

import pytest
from pydantic import BaseModel, Field
from sqlalchemy import VARCHAR, Column, Table, Text, select, text
from sqlalchemy.ext.asyncio import AsyncEngine

from projection_kit import Observation, Scope, Settings, SQLite, open_projection
from projection_kit.contracts.adapters import ModelAdapter
from projection_kit.contracts.errors import ReplayError
from projection_kit.destinations.delivery import deliver
from projection_kit.destinations.postgresql import PostgreSQLDestination
from tests.support.reporting import reporting

pytestmark = [pytest.mark.integration, pytest.mark.database]


class Source(BaseModel):
    id: str
    team: str = "a"
    status: str
    private: str = "private"


class Report(BaseModel):
    status: str


scope = Scope(reader="reporting", topics=frozenset({"a"}), policy_version="1")
adapter = ModelAdapter(source=Source, key=lambda item: item.id, topics=lambda item: {item.team})


def change(key: str, version: int, status: str, team: str = "a") -> Observation[Source]:
    return adapter.adapt(Source(id=key, status=status, team=team), revision=version)


async def contents(db: AsyncEngine, table: Table) -> dict[str, str]:
    async with db.connect() as conn:
        return {row.id: row.status for row in await conn.execute(select(table))}


def test_postgres_selective_mirror() -> None:
    async def run() -> None:
        async with reporting(Column("status", Text, nullable=False)) as (db, table):
            sink: PostgreSQLDestination[Source, Report] = PostgreSQLDestination(db, table, Report)
            await sink.install()
            async with open_projection(Source, Settings(backend=SQLite(), chunk_size=1)) as writer:
                await writer.commit(
                    [change("x", 1, "new"), change("y", 1, "new"), change("z", 1, "new", "b")]
                )
                first = await deliver(writer, scope, sink)
                assert await contents(db, table) == {"x": "new", "y": "new"}
                async with db.connect() as conn:
                    xid = await conn.scalar(
                        text(f"SELECT xmin::text FROM {table.fullname} WHERE id='x'")
                    )
                modified = Source(id="x", status="new", private="changed")
                await writer.commit(
                    [adapter.adapt(modified, revision=2), change("y", 2, "old", "b")]
                )
                second = await deliver(writer, scope, sink)
                assert second.seq > first.seq
                assert await contents(db, table) == {"x": "new"}
                async with db.connect() as conn:
                    assert (
                        await conn.scalar(
                            text(f"SELECT xmin::text FROM {table.fullname} WHERE id='x'")
                        )
                        == xid
                    )
                await writer.commit([change("x", 3, "done")])
                assert await deliver(writer, scope, sink) == await sink.checkpoint()
                assert await contents(db, table) == {"x": "done"}
                await writer.commit([Observation[Source](key="x", revision=4, row=None)])
                await deliver(writer, scope, sink)
                assert await contents(db, table) == {}
                await deliver(writer, scope.model_copy(update={"topics": frozenset({"b"})}), sink)
                assert await contents(db, table) == {"y": "old", "z": "new"}
                await deliver(writer, scope, sink)
                assert await contents(db, table) == {}

    asyncio.run(run())


def test_interrupted_replacement_reopens_after_history_expires() -> None:
    def convert(item: Source) -> Report:
        if item.status == "bad":
            raise ValueError("mapping failed")
        return Report(status=item.status.upper())

    async def run() -> None:
        settings = Settings(backend=SQLite(), chunk_size=1, capacity=1, retention=1)
        async with (
            reporting(Column("status", Text, nullable=False)) as (db, table),
            reporting(Column("status", Text, nullable=False)) as (other, second),
            open_projection(Source, settings) as writer,
        ):
            sink = PostgreSQLDestination(db, table, Report, transform=convert)
            healthy: PostgreSQLDestination[Source, Report] = PostgreSQLDestination(
                other, second, Report
            )
            await sink.install()
            await healthy.install()
            await writer.commit([change("a", 1, "old")])
            first = await deliver(writer, scope, sink)
            await writer.commit([change("a", 2, "changed")])
            await writer.commit([change("b", 1, "bad")])
            with pytest.raises(ValueError, match="mapping failed"):
                await deliver(writer, scope, sink)
            assert await contents(db, table) == {"a": "OLD"}
            assert await sink.checkpoint() == first
            latest = await deliver(writer, scope, healthy)
            assert await contents(other, second) == {"a": "changed", "b": "bad"}
            reopened: PostgreSQLDestination[Source, Report] = PostgreSQLDestination(
                db, table, Report, transform=lambda x: Report(status=x.status.upper())
            )
            await reopened.install()
            assert await reopened.checkpoint() == first
            assert await deliver(writer, scope, reopened) == latest
            assert await deliver(writer, scope, reopened) == latest
            assert await contents(db, table) == {"a": "CHANGED", "b": "BAD"}
            with pytest.raises(ReplayError):
                async with sink.transaction(first, latest, replace=False):
                    pytest.fail("stale writer entered transaction")
            with pytest.raises(ValueError, match="non-key"):
                PostgreSQLDestination(db, table, Source)
            autocommit = db.execution_options(isolation_level="AUTOCOMMIT")
            unsafe = PostgreSQLDestination(autocommit, table, Report, transform=convert)
            with pytest.raises(ValueError, match="transactional"):
                async with unsafe.transaction(latest, latest, replace=True):
                    pytest.fail("autocommit allowed")

    asyncio.run(run())


def test_reject_lossy_keys_and_excluded_fields_before_install() -> None:
    from sqlalchemy import CHAR, MetaData
    from sqlalchemy.dialects.postgresql import CITEXT

    from projection_kit.storage.server import database

    class Hidden(BaseModel):
        status: str = Field(exclude=True)

    class SometimesHidden(BaseModel):
        status: str = Field(exclude_if=lambda status: status == "closed")

    db = database("postgresql+psycopg://localhost/unused")
    for kind in (CHAR(6), CITEXT(), Text()):
        table = Table(
            "report", MetaData(), Column("id", kind, primary_key=True), Column("status", Text)
        )
        if type(kind) is Text:
            with pytest.raises(ValueError, match="status"):
                PostgreSQLDestination(db, table, Hidden)
            with pytest.raises(ValueError, match="status"):
                PostgreSQLDestination(db, table, SometimesHidden)
        else:
            with pytest.raises(ValueError, match="primary key"):
                PostgreSQLDestination(db, table, Report)


def test_installed_key_must_match_declared_text_semantics() -> None:
    async def run() -> None:
        async with reporting(Column("status", Text)) as (db, table):
            async with db.begin() as conn:
                await conn.execute(
                    text(f"ALTER TABLE {table.fullname} ALTER COLUMN id TYPE CHAR(6)")
                )
            with pytest.raises(ValueError, match="primary key"):
                await PostgreSQLDestination[Source, Report](db, table, Report).install()

    asyncio.run(run())


def test_snapshot_reassigns_unique_value_after_removal() -> None:
    from sqlalchemy.exc import IntegrityError

    class AliasedReport(BaseModel):
        status: str = Field("unknown", alias="displayStatus")

    async def run() -> None:
        async with (
            reporting(Column("status", Text, unique=True)) as (db, table),
            open_projection(Source, Settings(backend=SQLite(), chunk_size=1)) as writer,
        ):
            sink = PostgreSQLDestination[Source, AliasedReport](db, table, AliasedReport)
            await sink.install()
            await writer.commit([change("old", 1, "shared"), change("stable", 1, "same")])
            first = await deliver(writer, scope, sink)
            await writer.commit(
                [Observation[Source](key="old", revision=2, row=None), change("new", 1, "shared")]
            )
            replacement = scope.model_copy(update={"policy_version": "2"})
            latest = await deliver(writer, replacement, sink)
            assert latest != first and latest == await sink.checkpoint()
            expected = {"new": "shared", "stable": "same"}
            assert await contents(db, table) == expected
            await writer.commit(
                [
                    Observation[Source](key="stable", revision=2, row=None),
                    change("duplicate", 1, "shared"),
                ]
            )
            with pytest.raises(IntegrityError):
                await deliver(writer, scope, sink)
            assert await sink.checkpoint() == latest
            assert await contents(db, table) == expected

    asyncio.run(run())


def test_varchar_bound_rejects_truncated_spaces_on_delta() -> None:
    async def run() -> None:
        async with (
            reporting(Column("status", Text)) as (db, table),
            open_projection(Source) as writer,
        ):
            async with db.begin() as conn:
                await conn.execute(
                    text(f"ALTER TABLE {table.fullname} ALTER COLUMN id TYPE VARCHAR(1)")
                )
            table.c.id.type = VARCHAR(1)
            sink = PostgreSQLDestination[Source, Report](db, table, Report)
            await sink.install()
            await writer.commit([change("a", 1, "first")])
            cursor = await deliver(writer, scope, sink)
            await writer.commit([change("a ", 1, "second")])
            with pytest.raises(ValueError, match="VARCHAR length"):
                await deliver(writer, scope, sink)
            assert await sink.checkpoint() == cursor
            assert await contents(db, table) == {"a": "first"}

    asyncio.run(run())


def test_callable_defaults_are_independent_on_snapshot_and_delta() -> None:
    from uuid import uuid4

    from sqlalchemy import UUID

    async def run() -> None:
        async with (
            reporting(
                Column("status", Text),
                Column("tracking", UUID, default=uuid4, unique=True, nullable=False),
            ) as (db, table),
            open_projection(Source) as writer,
        ):
            sink = PostgreSQLDestination[Source, Report](db, table, Report)
            await sink.install()
            await writer.commit([change("a", 1, "open"), change("b", 1, "closed")])
            await deliver(writer, scope, sink)
            async with db.connect() as conn:
                old = dict(
                    (await conn.execute(select(table.c.id, table.c.tracking))).tuples().all()
                )
            assert len(set(old.values())) == 2
            await writer.commit([change("a", 2, "done"), change("c", 1, "open")])
            await deliver(writer, scope, sink)
            async with db.connect() as conn:
                new = dict(
                    (await conn.execute(select(table.c.id, table.c.tracking))).tuples().all()
                )
            assert old.items() <= new.items() and len(set(new.values())) == 3

    asyncio.run(run())


def test_native_enum_type_is_owned_by_the_application() -> None:
    from uuid import uuid4

    from sqlalchemy import Enum

    async def run() -> None:
        status = Enum("open", "closed", name="ticket_" + uuid4().hex, inherit_schema=True)
        async with (
            reporting(Column("status", status)) as (db, table),
            open_projection(Source) as writer,
        ):
            sink = PostgreSQLDestination[Source, Report](db, table, Report)
            await sink.install()
            await writer.commit([change("a", 1, "open")])
            await deliver(writer, scope, sink)
            await writer.commit([change("a", 2, "closed")])
            await deliver(writer, scope.model_copy(update={"policy_version": "2"}), sink)
            assert await contents(db, table) == {"a": "closed"}
            assert status.schema == table.schema

    asyncio.run(run())


def test_bounded_output_preserves_prior_state_on_overflow() -> None:
    async def run() -> None:
        async with (
            reporting(Column("status", VARCHAR(4))) as (db, table),
            open_projection(Source) as writer,
        ):
            sink = PostgreSQLDestination[Source, Report](db, table, Report)
            await sink.install()
            await writer.commit([change("a", 1, "open")])
            first = await deliver(writer, scope, sink)
            await writer.commit([change("a", 2, "open ")])
            for view in (scope, scope.model_copy(update={"policy_version": "2"})):
                with pytest.raises(ValueError, match="status"):
                    await deliver(writer, view, sink)
                assert await sink.checkpoint() == first
                assert await contents(db, table) == {"a": "open"}

    asyncio.run(run())


def test_install_rejects_deferred_key_and_undeclared_output_bounds() -> None:
    async def run() -> None:
        async with reporting(Column("status", Text)) as (db, table):
            sink = PostgreSQLDestination[Source, Report](db, table, Report)
            async with db.begin() as conn:
                await conn.execute(
                    text(
                        f"ALTER TABLE {table.fullname} DROP CONSTRAINT tickets_pkey, ADD PRIMARY KEY (id) DEFERRABLE"
                    )
                )
            with pytest.raises(ValueError, match="primary key"):
                await sink.install()
            async with db.begin() as conn:
                await conn.execute(
                    text(
                        f"ALTER TABLE {table.fullname} DROP CONSTRAINT tickets_pkey, ADD PRIMARY KEY (id), ALTER COLUMN status TYPE VARCHAR(4)"
                    )
                )
            with pytest.raises(ValueError, match="status"):
                await sink.install()

    asyncio.run(run())
