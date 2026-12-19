"""Three independently polled datasets, one local query, no remote joins."""

import asyncio
import sqlite3
from contextlib import ExitStack, aclosing, closing
from pathlib import Path
from tempfile import TemporaryDirectory

from pydantic import BaseModel

from projection_kit import Observation, Page, Projection, Row, Scope
from projection_kit.configuration.writer import PollSettings
from projection_kit.contracts.models import Snapshot
from projection_kit.ingestion.polling import Poller, SnapshotPoller
from projection_kit.ingestion.registry import ProjectionRegistry
from projection_kit.publication.engine import Engine
from projection_kit.replica.sqlite import Replica
from projection_kit.storage.journal import Journal

# Fixture authorization. A real host derives grants from the authenticated reader.
GRANT = Scope(reader="demo", policy_version="1", topics=frozenset({"operations"}))


class Ticket(BaseModel):
    product_id: str
    status: str


class Product(BaseModel):
    name: str


class Incident(BaseModel):
    products: tuple[str, ...]
    active: bool


class Impact(BaseModel):
    ticket: str
    product: str
    incident: str


class Changes[T: BaseModel]:
    """Fixture for a windowed API that deliberately repeats its latest observation."""

    def __init__(self, key: str, value: T):
        self.key = key
        self.value = value
        self.revision = 1

    async def fetch(self, since: int, until: int, token: str | None) -> Page[T]:
        row = Row[T](key=self.key, topics=GRANT.topics, value=self.value)
        change = Observation[T](key=row.key, revision=self.revision, row=row)
        return Page[T](observations=(change,))


class Catalog:
    async def fetch_snapshot(self) -> Snapshot[Product]:
        product = Row[Product](key="p1", topics=GRANT.topics, value=Product(name="Delivery"))
        return Snapshot[Product](revision=1, total=1, rows=(product,))


def affected(db: sqlite3.Connection, status: str) -> list[Impact]:
    """Trusted application SQL. Filter values are bound parameters."""
    result = db.execute(
        """
        SELECT t.key, json_extract(p.payload, '$.value.name'), i.key
        FROM incidents.items i
        JOIN json_each(i.payload, '$.value.products') x
        JOIN catalog.items p ON p.key = x.value
        JOIN tickets.items t ON json_extract(t.payload, '$.value.product_id') = p.key
        WHERE json_extract(i.payload, '$.value.active') = 1
          AND json_extract(t.payload, '$.value.status') = ?
        ORDER BY t.key, i.key
    """,
        (status,),
    )
    return [Impact(ticket=t, product=p, incident=i) for t, p, i in result]


async def mirror[T: BaseModel](engine: Projection[T], replica: Replica[T]) -> None:
    """Wait for the next complete fixture change, including replay after disconnection."""
    prior = replica.cursor
    async with aclosing(engine.watch(GRANT, prior)) as frames:
        async for frame in frames:
            replica.apply(frame)
            if frame.through.seq > (prior.seq if prior else 0) and (
                not frame.chunk or frame.chunk.final
            ):
                return


async def demo(directory: Path) -> tuple[list[Impact], list[Impact]]:
    # One trusted directory per reader and scope. This fixture starts with fresh files.
    with ExitStack() as stack:

        def partition[T: BaseModel](model: type[T], name: str) -> tuple[Engine[T], Replica[T]]:
            journal = stack.enter_context(Journal(model))
            replica = stack.enter_context(Replica(model, directory / name))
            return Engine(journal), replica

        tickets, queue = partition(Ticket, "tickets")
        products, catalog = partition(Product, "catalog")
        incidents, alerts = partition(Incident, "incidents")
        feed = Changes("i1", Incident(products=("p1",), active=True))
        registry = ProjectionRegistry()
        registry.register(
            "tickets", Poller(tickets, Changes("t1", Ticket(product_id="p1", status="open")))
        )
        registry.register("taxonomy", SnapshotPoller(products, Catalog()))
        registry.register(
            "incidents", Poller(incidents, feed, settings=PollSettings(interval=0.05))
        )
        async with registry.running(), asyncio.timeout(5):
            async with asyncio.TaskGroup() as tasks:
                tasks.create_task(mirror(tickets, queue))
                tasks.create_task(mirror(products, catalog))
                tasks.create_task(mirror(incidents, alerts))
            db = stack.enter_context(closing(sqlite3.connect(":memory:", uri=True)))
            for alias in ("tickets", "catalog", "incidents"):
                uri = (directory / alias).resolve().as_uri() + "?mode=ro"
                db.execute("ATTACH DATABASE ? AS ?", (uri, alias))
            first = affected(db, "open")
            feed.value = Incident(products=("p1",), active=False)
            feed.revision += 1
            await mirror(incidents, alerts)
            return first, affected(db, "open")


if __name__ == "__main__":
    with TemporaryDirectory() as root:
        before, after = asyncio.run(demo(Path(root)))
        print("Active incident:", before)
        print("After resolution:", after)
