"""Exercise structured delivery against the real scoped stream."""

import asyncio
import json

import pytest
from pydantic import BaseModel

from examples.demo import Ticket, edit
from projection_kit import Scope
from projection_kit.destinations.delivery import deliver
from projection_kit.emissions.delivery import EmissionDestination
from projection_kit.emissions.events import Emission
from projection_kit.publication.engine import Engine
from projection_kit.storage.journal import Journal

pytestmark = pytest.mark.integration
SCOPE = Scope(reader="routing", topics=frozenset({"payments"}), policy_version="1")


class Status(BaseModel, frozen=True, strict=True, extra="forbid"):
    status: str


def test_direct() -> None:
    async def run() -> None:
        sent: list[Emission[Status]] = []

        async def publish(event: Emission[Status]) -> None:
            sent.append(event)

        dest = EmissionDestination(model=Status, publish=publish, projection="tickets")
        with Journal(Ticket) as journal:
            writer = Engine(journal, capacity=4)
            await writer.commit([edit("A", 1, "open"), edit("B", 1, "private", "other")])
            await deliver(writer, SCOPE, dest)
            await deliver(writer, SCOPE, dest)
            assert len(sent) == 1
            assert type(sent[0]) is Emission[Status]
            assert json.loads(sent[0].model_dump_json()) == {
                "schema_version": 1,
                "projection": "tickets",
                "event_type": "record.updated",
                "delivery_id": 1,
                "record_id": "A",
                "changes": {"status": "open"},
            }
            await writer.commit([edit("A", 2, "closed", "other")])
            await deliver(writer, SCOPE, dest)
            assert sent[-1].event_type == "record.removed"
            assert sent[-1].changes is None

    asyncio.run(run())


@pytest.mark.parametrize("lost", [True, False])
def test_uncertain_send_reconciles_even_if_change_reverts(lost: bool) -> None:
    async def run() -> None:
        sent: list[Emission[Status]] = []

        async def publish(event: Emission[Status]) -> None:
            sent.append(event)
            if len(sent) == 2:
                raise TimeoutError

        dest = EmissionDestination(model=Status, publish=publish)
        with Journal(Ticket) as journal:
            writer = Engine(journal, capacity=4)
            await writer.commit([edit("A", 1, "open")])
            await deliver(writer, SCOPE, dest)
            await writer.commit([edit("A", 2, "closed")])
            with pytest.raises(TimeoutError):
                await deliver(writer, SCOPE, dest)
            assert await dest.checkpoint() is None
            await writer.commit([edit("A", 3, "open", "other" if lost else "payments")])
            cursor = await deliver(writer, SCOPE, dest)
            assert await dest.checkpoint() == cursor
            assert [e.delivery_id for e in sent] == [1, 2, 3]
            assert sent[-1].changes == (None if lost else Status(status="open"))

    asyncio.run(run())


def test_sparse_and_explicit_null() -> None:
    from projection_kit.contracts.adapters import ModelAdapter

    class Record(BaseModel):
        status: str
        owner: str | None
        private: str

    class Patch(BaseModel, frozen=True, strict=True, extra="forbid"):
        status: str | None = None
        owner: str | None = None

    async def run() -> None:
        patches: list[object] = []

        async def publish(event: Emission[Patch]) -> None:
            assert event.model_dump(mode="json") == json.loads(event.model_dump_json())
            patches.append(event.model_dump()["changes"])

        dest = EmissionDestination(model=Patch, publish=publish)
        adapter = ModelAdapter(source=Record, key=lambda _: "A", topics=lambda _: {"payments"})
        with Journal(Record) as journal:
            writer = Engine(journal, capacity=4)
            for rev, (status, owner) in enumerate(
                [("open", "Grace"), ("open", "Grace"), ("closed", "Grace"), ("closed", None)], 1
            ):
                row = Record(status=status, owner=owner, private=str(rev))
                await writer.commit([adapter.adapt(row, revision=rev)])
                await deliver(writer, SCOPE, dest)
        assert patches == [
            {"status": "open", "owner": "Grace"},
            {"status": "closed"},
            {"owner": None},
        ]

    asyncio.run(run())


def test_cancelled_snapshot_and_overlapping_writer() -> None:
    from projection_kit import Row
    from projection_kit.contracts.errors import ReplayError
    from projection_kit.contracts.models import Cursor, Frame

    async def run() -> None:
        sent: list[Emission[Status]] = []

        async def publish(event: Emission[Status]) -> None:
            sent.append(event)

        dest = EmissionDestination(model=Status, publish=publish)
        through = Cursor(binding="view", seq=1)
        row = Row(key="A", topics=SCOPE.topics, value=Ticket(status="open"))
        frame = Frame(start=None, through=through, upserts=(row,))
        with pytest.raises(asyncio.CancelledError):
            async with dest.transaction(None, through, replace=True) as write:
                await write(frame)
                with pytest.raises(ReplayError):
                    async with dest.transaction(None, through, replace=True):
                        pytest.fail("accepted a second writer")
                raise asyncio.CancelledError
        assert not sent and await dest.checkpoint() is None
        async with dest.transaction(None, through, replace=True) as write:
            await write(frame)
        async with dest.transaction(through, Cursor(binding="view", seq=2), replace=True):
            pass
        assert [e.event_type for e in sent] == ["record.updated", "record.removed"]

    asyncio.run(run())


def test_invalid_envelope() -> None:
    event = {
        "record_id": "A",
        "projection": "tickets",
        "delivery_id": 1,
        "event_type": "record.updated",
        "changes": {"status": "open"},
    }
    for invalid in (
        {"schema_version": 2},
        {"changes": None},
        {"event_type": "record.removed"},
        {"private": True},
        {"changes": {"status": "open", "private": 1}},
    ):
        with pytest.raises(ValueError):
            Emission[Status].model_validate(event | invalid)


@pytest.mark.database
def test_install_refuses_unregistered_queue() -> None:
    """A queue without a binding could contain deliveries for a different receiver."""
    from sqlalchemy import Column, Text, text

    from projection_kit.emissions.outbox import Outbox
    from tests.support.reporting import reporting

    async def run() -> None:
        async with reporting(Column("status", Text)) as (db, table):
            outbox = Outbox(db, table, Status, destination="routing")
            queue = f"{table.schema}.routing_outbox"
            async with db.begin() as conn:
                await conn.exec_driver_sql(f"""
                    CREATE TABLE {queue} (id text PRIMARY KEY, delivery_id bigint, changes jsonb);
                    INSERT INTO {queue} VALUES ('A', 42, NULL)
                """)
            with pytest.raises(ValueError, match="contract"):
                async with db.begin() as conn:
                    await outbox.install(conn)
            async with db.connect() as conn:
                assert (await conn.execute(text(f"SELECT * FROM {queue}"))).one() == ("A", 42, None)

    asyncio.run(run())


@pytest.mark.database
def test_install_requires_current_queue_and_explicit_binding() -> None:
    from sqlalchemy import Column, Text, text
    from sqlalchemy.exc import ProgrammingError

    from projection_kit.emissions.outbox import Outbox
    from tests.support.reporting import reporting

    async def run() -> None:
        async with reporting(Column("status", Text)) as (db, table):
            outbox = Outbox(db, table, Status, destination="routing")
            queue = f"{table.schema}.routing_outbox"
            targets = f"{table.schema}.pk_emission_targets"
            async with db.begin() as conn:
                await outbox.install(conn)
                await conn.execute(table.insert().values(id="A", status="open"))
            with pytest.raises(ValueError, match="projection"):
                async with db.begin() as conn:
                    await conn.exec_driver_sql(f"""
                        ALTER TABLE {targets} ALTER COLUMN wire_projection DROP NOT NULL;
                        UPDATE {targets} SET wire_projection = NULL
                    """)
                    await outbox.install(conn)
            for relation, field in ((queue, "retry_seconds"), (targets, "last_ack")):
                with pytest.raises(ProgrammingError, match=field):
                    async with db.begin() as conn:
                        await conn.exec_driver_sql(f"ALTER TABLE {relation} DROP COLUMN {field}")
                        await outbox.install(conn)
            with pytest.raises(ProgrammingError, match="routing_outbox"):
                async with db.begin() as conn:
                    await conn.exec_driver_sql(f"ALTER TABLE {queue} RENAME TO archived")
                    await outbox.install(conn)
            async with db.connect() as conn:
                assert await conn.scalar(text(f"SELECT delivery_id FROM {queue}")) == 1

    asyncio.run(run())


@pytest.mark.database
def test_json_null_is_not_a_removal() -> None:
    from sqlalchemy import Column, Text, text

    from projection_kit.emissions.outbox import Outbox
    from tests.support.reporting import reporting

    async def publish(event: Emission[Status]) -> None:
        pytest.fail("sent a corrupt outbox row")

    async def run() -> None:
        async with reporting(Column("status", Text)) as (db, table):
            queue = Outbox(db, table, Status, destination="routing")
            async with db.begin() as conn:
                await queue.install(conn)
                await conn.execute(table.insert().values(id="A", status="new"))
                await conn.execute(
                    text(f"UPDATE {table.schema}.routing_outbox SET changes='null'::jsonb")
                )
            for _ in range(2):
                with pytest.raises(ValueError, match="only SQL NULL"):
                    await queue.send_one(publish)

    asyncio.run(run())


def test_typed_wire_schema() -> None:
    schema = Emission[Status].model_json_schema(mode="serialization")
    assert {"$ref": "#/$defs/Status"} in schema["properties"]["changes"]["anyOf"]
    assert schema["$defs"]["Status"]["properties"]["status"]["type"] == "string"


def test_selected_fields_and_status() -> None:
    from typing import Any

    from pydantic import Field

    from projection_kit.contracts.adapters import ModelAdapter

    class Item(BaseModel):
        name: str = Field(min_length=1)
        team: str = Field(default_factory=lambda: "payments", validate_default=True)
        owner: str | None
        secret: str

    async def run() -> None:
        events: list[Emission[Any]] = []

        async def publish(event: Emission[Any]) -> None:
            events.append(event)
            assert (await dest.status()).state == "running"

        dest = EmissionDestination.from_model(
            Item, include={"owner", "name", "team"}, publish=publish
        )
        await dest.install()
        adapter = ModelAdapter(source=Item, key=lambda item: "X", topics=lambda item: {"payments"})
        with Journal(Item) as journal:
            writer = Engine(journal)
            for i, owner in enumerate(("Ada", None), 1):
                row = Item(name="test", owner=owner, secret="private")
                await writer.commit([adapter.adapt(row, revision=i)])
                cursor = await deliver(writer, SCOPE, dest)
            status = await dest.status()
            assert status.state == "idle" and status.checkpoint == cursor
            assert status.pending == 0 and status.last_acknowledged_id == 2
            assert events[0].changed_fields == {"owner", "name", "team"}
            assert events[0].changes is not None and events[0].changes.team == "payments"
            assert events[1].changes is not None and events[1].changes.team is None
            assert events[1].changed_fields == {"owner"}
            assert events[1].changed("owner") and not events[1].changed("name")
            assert events[1].model_dump()["changes"] == {"owner": None}
            assert not events[1].is_removal
            assert "secret" not in events[0].model_dump_json()
            assert Item.model_fields["owner"].is_required()
            with pytest.raises(ValueError):
                type(events[0]).model_validate(events[0].model_dump() | {"changes": {"name": ""}})
            with pytest.raises(ValueError):
                type(events[0]).model_validate(events[0].model_dump() | {"changes": {"name": None}})
            with pytest.raises(ValueError, match="declared"):
                EmissionDestination.from_model(Item, include={"typo"}, publish=publish)

    asyncio.run(run())


def test_alias_and_unknown_selection_fail_before_delivery() -> None:
    from pydantic import Field

    class Wrong(BaseModel):
        state: str = Field(alias="status")

    async def fail(event: object) -> None:
        pytest.fail("invalid mapping reached the callback")

    with pytest.raises(ValueError, match="alias"):
        EmissionDestination(model=Wrong, publish=fail)
    with pytest.raises(ValueError, match="alias"):
        EmissionDestination.from_model(Wrong, include={"state"}, publish=fail)

    async def run() -> None:
        with Journal(Status) as journal:

            class Missing(BaseModel):
                typo: str

            dest = EmissionDestination(model=Missing, publish=fail)
            with pytest.raises(ValueError, match="typo"):
                await deliver(Engine(journal), SCOPE, dest)
            assert (await dest.status()).state == "failed"

    asyncio.run(run())


@pytest.mark.database
def test_managed_durable_retry_and_numeric_updates() -> None:
    from sqlalchemy import Column
    from sqlalchemy.dialects.postgresql import JSONB

    from projection_kit.contracts.adapters import ModelAdapter
    from projection_kit.emissions.delivery import PostgreSQLDelivery
    from tests.support.reporting import reporting

    class Scores(BaseModel):
        data: dict[str, int | float]

    async def run() -> None:
        events: list[Emission[Scores]] = []

        async def send(event: Emission[Scores]) -> None:
            events.append(event)
            if len(events) == 1:
                raise TimeoutError

        async with reporting(Column("data", JSONB)) as (db, table):
            config = PostgreSQLDelivery(engine=db, table=table, destination="scores")

            def make() -> EmissionDestination[Scores]:
                return EmissionDestination(
                    model=Scores, projection="metrics", delivery=config, publish=send
                )

            dest = make()
            await dest.install()
            adapter = ModelAdapter(
                source=Scores, key=lambda item: "X", topics=lambda item: {"payments"}
            )
            with Journal(Scores) as journal:
                writer = Engine(journal)
                for i, n in enumerate((1, 1.0, 1), 1):
                    await writer.commit([adapter.adapt(Scores(data={"n": n}), revision=i)])
                    cursor = await deliver(writer, SCOPE, dest)
                    status = await dest.status()
                    assert status.checkpoint == cursor and status.delivery == "durable"
                    assert events[-1].projection == "metrics"
                    assert events[-1].changes is not None
                    assert type(events[-1].changes.data["n"]) is type(n)
                    if i == 1:
                        assert status.pending == status.retrying == 1
                        assert status.last_acknowledged_id is None
                        dest = make()
                        assert await dest.status() == status
                    else:
                        assert not status.pending and not status.retrying
                        assert status.last_acknowledged_id == events[-1].delivery_id
                assert len(events) == 3
                assert await make().status() == status

    asyncio.run(run())


def test_base_example(capsys: pytest.CaptureFixture[str]) -> None:
    from examples.emissions import main

    asyncio.run(main())
    rows = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [r["changes"] for r in rows] == [{"state": "queued"}, {"state": "passed"}, None]
    assert [r["delivery_id"] for r in rows] == [1, 2, 3]


@pytest.mark.database
def test_misconfigured_receiver_cannot_advance_checkpoint() -> None:
    from sqlalchemy import Column, Text, text

    from projection_kit.emissions.delivery import PostgreSQLDelivery
    from tests.support.reporting import reporting

    async def publish(event: Emission[Status]) -> None:
        pytest.fail("unexpected delivery")

    async def run() -> None:
        async with reporting(Column("status", Text)) as (db, table):
            config = PostgreSQLDelivery(engine=db, table=table, destination="notify")
            current = EmissionDestination(model=Status, publish=publish, delivery=config)
            wrong = EmissionDestination(
                model=Status, publish=publish, delivery=config, projection="other"
            )
            with Journal(Ticket) as journal:
                writer = Engine(journal)
                await writer.commit([edit("T1", 1, "pending")])
                with pytest.raises(ValueError, match="install"):
                    await deliver(writer, SCOPE, current)
                await current.install()
                with pytest.raises(ValueError, match="projection"):
                    await deliver(writer, SCOPE, wrong)
                async with db.begin() as conn:
                    await conn.execute(
                        text(f"ALTER TABLE {table.fullname} DISABLE TRIGGER notify_outbox")
                    )
                with pytest.raises(ValueError, match="disabled"):
                    await deliver(writer, SCOPE, current)
                assert await current.checkpoint() is None

    asyncio.run(run())


@pytest.mark.database
def test_new_receiver_seeds_once_and_catches_up_before_sending() -> None:
    """Queue an existing view once and replace stale grants before releasing any rows."""
    from sqlalchemy import Column, Text

    from projection_kit.destinations.postgresql import PostgreSQLDestination
    from projection_kit.emissions.delivery import PostgreSQLDelivery
    from tests.support.reporting import reporting

    async def run() -> None:
        events: list[Emission[Status]] = []

        async def receive(event: Emission[Status]) -> None:
            events.append(event)

        with pytest.raises(ValueError, match="PostgreSQL"):
            await EmissionDestination(model=Status, publish=receive).install(seed_existing=True)

        async with reporting(Column("status", Text)) as (db, table):
            mirror = PostgreSQLDestination[Ticket, Status](db, table, Status)
            await mirror.install()
            with Journal(Ticket) as journal:
                writer = Engine(journal)
                await writer.commit([edit("T1", 1, "open"), edit("T2", 1, "private")])
                await deliver(writer, SCOPE, mirror)
                dest = EmissionDestination(
                    model=Status,
                    publish=receive,
                    delivery=PostgreSQLDelivery(engine=db, table=table, destination="fresh"),
                )
                await dest.install(seed_existing=True)
                assert (await dest.status()).pending == 2
                await writer.commit([edit("T2", 2, "private", "other")])
                await deliver(writer, SCOPE, dest)
                assert len(events) == 2
                assert {event.record_id: event.changes for event in events} == {
                    "T1": Status(status="open"),
                    "T2": None,
                }
                await dest.install(seed_existing=True)
                assert (await dest.status()).pending == 0

    asyncio.run(run())


@pytest.mark.database
def test_bridge_bootstraps_existing_report_once() -> None:
    """Seed a new destination without leaking fields or overwriting pending patches."""
    from sqlalchemy import Column, Text

    from projection_kit.emissions.outbox import Outbox
    from tests.support.reporting import reporting

    class Changes(BaseModel, extra="forbid"):
        status: str | None = None
        assignee: str | None = None

    async def run() -> None:
        async with reporting(
            Column("status", Text), Column("assignee", Text), Column("private", Text)
        ) as (db, table):
            outbox = Outbox(db, table, Changes, destination="fresh")
            existing = Outbox(db, table, Changes, destination="changes_only")
            seen: list[Emission[Changes]] = []

            async def record(event: Emission[Changes]) -> None:
                seen.append(event)

            async with db.begin() as conn:
                await conn.execute(table.insert().values(id="T1", status="open", private="hidden"))
                await existing.install(conn)
            with pytest.raises(RuntimeError, match="abort"):
                async with db.begin() as conn:
                    await outbox.install(conn, seed_existing=True)
                    raise RuntimeError("abort")
            async with db.begin() as conn:
                await outbox.install(conn, seed_existing=True)
            assert not await existing.send_one(record)
            assert await outbox.send_one(record)
            assert seen[0].model_dump()["changes"] == {"status": "open", "assignee": None}
            async with db.begin() as conn:
                await outbox.install(conn, seed_existing=True)
            assert not await outbox.send_one(record)
            async with db.begin() as conn:
                await conn.execute(table.update().values(status="done"))
                await outbox.install(conn, seed_existing=True)
            assert await outbox.send_one(record)
            assert seen[-1].model_dump()["changes"] == {"status": "done"}

    asyncio.run(run())


@pytest.mark.database
def test_managed_delivery_requires_unambiguous_columns() -> None:
    from typing import get_type_hints

    from sqlalchemy import Column, Table, Text
    from sqlalchemy.ext.asyncio import AsyncEngine

    from projection_kit.emissions.delivery import PostgreSQLDelivery
    from tests.support.reporting import reporting

    class Patch(BaseModel):
        status: str | None = None
        owner: str | None = None

    async def send(event: Emission[Patch]) -> None:
        pytest.fail("Invalid mappings must fail before delivery")

    async def check() -> None:
        async with reporting(
            Column("owner", Text, key="status"), Column("status", Text, key="owner")
        ) as (db, table):
            config = PostgreSQLDelivery(engine=db, table=table, destination="changes")
            with pytest.raises(ValueError, match="physical"):
                EmissionDestination(model=Patch, delivery=config, publish=send)
        from projection_kit.contracts.adapters import ModelAdapter

        received: list[dict[str, object]] = []

        async def capture(event: Emission[Patch]) -> None:
            assert event.changes is not None
            received.append(event.changes.model_dump(exclude_unset=True))

        async with reporting(Column("owner", Text), Column("status", Text)) as (db, table):
            dest = EmissionDestination(
                model=Patch,
                publish=capture,
                delivery=PostgreSQLDelivery(engine=db, table=table, destination="changes"),
            )
            await dest.install()
            adapter = ModelAdapter(
                source=Patch, key=lambda row: "k", topics=lambda row: {"payments"}
            )
            with Journal(Patch) as journal:
                writer = Engine(journal)
                for revision, status in enumerate(("open", "closed"), 1):
                    row = Patch(status=status, owner="Sarah")
                    await writer.commit([adapter.adapt(row, revision=revision)])
                    await deliver(writer, SCOPE, dest)
        assert received == [{"status": "open", "owner": "Sarah"}, {"status": "closed"}]
        hints = get_type_hints(PostgreSQLDelivery)
        assert hints["engine"] is AsyncEngine and hints["table"] is Table

    asyncio.run(check())
