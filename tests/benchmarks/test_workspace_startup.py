"""Cold and resumed workspaces sharing a partitioned PostgreSQL inventory."""

import asyncio
import os
from pathlib import Path
from time import perf_counter
from uuid import uuid4

import httpx
import pytest

from examples.tickets import Ticket, edit
from projection_kit import Scope
from projection_kit.query.models import View
from projection_kit.storage.server import database, install
from projection_kit.storage.sql import writer
from projection_kit.transport.api import create_multiplex_app
from projection_kit.transport.channels import channel
from projection_kit.workspace.client import ProjectionClient
from tests.support.host import identify
from tests.support.loopback import serve
from tests.support.workspace import Selection

pytestmark = [pytest.mark.integration, pytest.mark.database, pytest.mark.benchmark]


def test_scoped_startup(tmp_path: Path) -> None:
    """Two readers per team. Verify every authorized key and one offline edit per team."""
    url = os.getenv("PG_TEST_URL")
    if not url:
        pytest.skip("requires disposable PostgreSQL")
    teams = 50
    rows = 100_000
    readers = 100

    async def authorize(principal: str, query: Selection) -> Scope | None:
        if query.team != f"team-{int(principal) % teams}":
            return None
        return Scope(reader=principal, topics=frozenset({query.team}), policy_version="1")

    async def check(dsn: str) -> None:
        db = database(dsn)
        try:
            await install(db)
            async with writer(
                Ticket, db, uuid4().hex, chunk_size=500, snapshot_limit=2, retention=500
            ) as owner:
                for start in range(0, rows, 1000):
                    await owner.commit(
                        [
                            edit(f"k{i:06}", 1, "open", f"team-{i % teams}")
                            for i in range(start, start + 1000)
                        ]
                    )
                app = create_multiplex_app(
                    [channel("items", owner, Selection, authorize, share_payloads=True)],
                    identify=identify,
                    signing_key=os.urandom(32),
                )
                async with serve(app) as host:

                    async def run(reader: int, resumed: bool) -> float:
                        team = reader % teams
                        client = ProjectionClient(
                            host + "/v1/sync",
                            identity=str(reader),
                            directory=tmp_path,
                            http_factory=lambda: httpx.AsyncClient(
                                headers={"Authorization": f"Bearer {reader}"}, trust_env=False
                            ),
                        )
                        repo = client.subscribe("items", Ticket, Selection(team=f"team-{team}"))
                        async with client:
                            before = perf_counter()
                            try:
                                await client.wait_until_ready()
                            except TimeoutError:
                                missed.append(reader)
                                await client.wait_until_ready(150)
                            waits.append(perf_counter() - before)
                            elapsed = perf_counter() - started
                            assert repo.sequence == owner.head
                            page = await repo.read(
                                View(limit=rows // teams + 1), require_ready=True
                            )
                            assert len(page) == rows // teams
                            for row, i in zip(page, range(team, rows, teams), strict=True):
                                assert row.key == f"k{i:06}"
                                assert row.value.status == (
                                    "done" if resumed and i == team else "open"
                                )
                            return elapsed

                    for resumed in (False, True):
                        if resumed:
                            await owner.commit(
                                [edit(f"k{i:06}", 2, "done", f"team-{i}") for i in range(teams)]
                            )
                        missed: list[int] = []
                        waits: list[float] = []
                        started = perf_counter()
                        async with asyncio.TaskGroup() as tasks:
                            jobs = [tasks.create_task(run(i, resumed)) for i in range(readers)]
                        times = sorted(job.result() for job in jobs)
                        print(
                            f"{resumed=} default_timeouts={len(missed)} wait_p95={sorted(waits)[94]:.3f}s "
                            f"p50={times[49]:.3f}s p95={times[94]:.3f}s p99={times[98]:.3f}s",
                            flush=True,
                        )
        finally:
            await db.dispose()

    asyncio.run(check(url))
