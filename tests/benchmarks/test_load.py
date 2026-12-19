import asyncio
import os
import unittest
from contextlib import closing

import pytest

from examples.load import main, verify
from examples.load_metrics import Latency
from examples.tickets import Ticket, edit
from projection_kit import Scope
from projection_kit.engine import Engine
from projection_kit.journal import Journal
from projection_kit.replica import Replica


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
