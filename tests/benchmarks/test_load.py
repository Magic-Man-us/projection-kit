import asyncio
import os
import unittest
from contextlib import closing
from pathlib import Path
from time import perf_counter

import pytest

from examples.load import main, verify
from examples.load_metrics import Latency
from examples.tickets import Ticket, edit
from projection_kit import Row, Scope
from projection_kit.contracts.catalog import Catalog
from projection_kit.contracts.models import Cursor, Frame
from projection_kit.publication.engine import Engine
from projection_kit.query.models import View
from projection_kit.query.sqlite import configure_indexes
from projection_kit.replica.sqlite import Replica
from projection_kit.storage.journal import Journal
from tests.support.workspace import Selection, session


@pytest.mark.unit
class LoadTests(unittest.IsolatedAsyncioTestCase):
    def test_latency_nearest_rank_and_overflow(self) -> None:
        latency = Latency()
        self.assertEqual(latency.summary(), {"samples": 0})
        for i in range(1, 101):
            latency.add(i)
        self.assertEqual(
            latency.summary(),
            {
                "samples": 100,
                "mean_ms": 50.5,
                "p50_ms": 50,
                "p95_ms": 95,
                "p99_ms": 99,
                "above_6s": 0,
            },
        )
        for _ in range(2):
            latency.add(7000)
        self.assertEqual(latency.summary()["above_6s"], 2)
        self.assertNotIn("p99_ms", latency.summary())
        self.assertEqual(latency.drain()["samples"], 102)
        self.assertEqual(latency.summary(), {"samples": 0})

    async def test_verification_detects_divergence_outside_hot_key(self) -> None:
        with closing(Journal(Ticket)) as journal, closing(Replica(Ticket)) as local:
            engine = Engine(journal, chunk_size=1)
            grant = Scope(reader="a", policy_version="1", topics=frozenset({"payments"}))
            await engine.commit([edit("hot", 1, "old"), edit("cold", 1, "open")])
            local.apply(engine.sync(grant))
            await engine.commit([edit("hot", 2, "new")])
            local.apply(engine.sync(grant, local.cursor))
            await verify(engine, [grant], [local])
            await engine.commit([edit("cold", 2, "closed")])
            with self.assertRaisesRegex(RuntimeError, "divergent replica"):
                await verify(engine, [grant], [local])


@pytest.mark.integration
@pytest.mark.benchmark
@pytest.mark.parametrize("groups", [10, 1])
def test_sustained(groups: int, monkeypatch: pytest.MonkeyPatch) -> None:
    """Run the standalone workload against fresh in-memory SQLite only."""
    for key in ("LOAD_SQLITE_PATH", "LOAD_DATABASE_URL"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("LOAD_GROUPS", str(groups))
    monkeypatch.setenv("LOAD_SECONDS", os.getenv("LOAD_SECONDS", "1800"))
    asyncio.run(main())


@pytest.mark.integration
@pytest.mark.benchmark
def test_delta_behind_local_read(tmp_path: Path) -> None:
    """Isolate worker contention from the network, snapshot and index build times."""

    def ticket(key: str, status: str) -> Row[Ticket]:
        return Row[Ticket](key=key, topics=frozenset({"ci"}), value=Ticket(status=status))

    async def check() -> None:
        client = session("https://test", tmp_path)
        repo = client.subscribe("tickets", Ticket, Selection(team="ci"))
        catalog = Catalog.from_model(Ticket, include={"status"})
        view = View(sort="status", limit=50)
        rows = 20_000

        async def page(started: asyncio.Event) -> tuple[Row[Ticket], ...]:
            started.set()
            return await repo.read(view)

        def commit(delta: Frame[Ticket]) -> float:
            before = perf_counter()
            repo._replica.apply(delta)
            return before

        # Open the real file and worker without starting the HTTP stream.
        async with asyncio.timeout(30), client._stack:
            await client._open()
            previous = ticket("hot", "a0")
            snapshot = Frame[Ticket](
                start=None,
                through=Cursor(binding="ci", seq=0),
                upserts=(previous, *(ticket(str(i), "open") for i in range(rows - 1))),
            )
            await client._worker.call(repo._replica.apply, snapshot)
            client._confirm("tickets", 0, catalog, repaired=False)
            seq = 0
            for indexes in [(), ("status",)]:
                await client._worker.call(configure_indexes, repo._replica, catalog, indexes)
                wait, total = Latency(), Latency()
                for _ in range(20):
                    seq += 1
                    current = ticket("hot", f"a{seq}")
                    delta = Frame[Ticket](
                        start=seq - 1,
                        through=Cursor(binding="ci", seq=seq),
                        upserts=(current,),
                    )
                    started = asyncio.Event()

                    async with asyncio.TaskGroup() as tasks:
                        read = tasks.create_task(page(started))
                        await started.wait()
                        queued = perf_counter()
                        applying = await client._worker.call(commit, delta)
                        wait.add((applying - queued) * 1000)
                        total.add((perf_counter() - queued) * 1000)
                    client._confirm("tickets", seq, catalog, repaired=False)
                    assert len(read.result()) == view.limit and read.result()[0] == previous
                    assert await repo.get("hot") == current
                    previous = current
                print(f"{rows=} {indexes=} queue={wait.summary()} total={total.summary()}")

    asyncio.run(check())
