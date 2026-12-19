"""A durable source can be ahead of a projection after a process failure."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

import pytest
from pydantic import BaseModel

from projection_kit import Row, Scope, Settings, SQLite, open_projection
from projection_kit.contracts.errors import RevisionConflict, WriterUnavailable
from projection_kit.ingestion.feed import ChangeFeed, Revision


class Build(BaseModel):
    status: str
    internal: int = 0


class Badge(BaseModel):
    status: str


class Inventory:
    def __init__(self) -> None:
        self.rows: list[Revision[Build]] = []

    async def read_after(self, mark: int, limit: int) -> tuple[Revision[Build], ...]:
        return tuple(r for r in self.rows if r.revision > mark)[:limit]


def badge(key: str, build: Build) -> Row[Badge]:
    return Row(key=key, topics=frozenset({"ci"}), value=Badge(status=build.status))


@pytest.mark.integration
def test_commit_order_and_rollback() -> None:
    async def check() -> None:
        source = Inventory()
        async with open_projection(Badge) as engine:
            feed = ChangeFeed(engine, source, badge, batch_size=1)

            @asynccontextmanager
            async def transaction() -> AsyncIterator[list[Revision[Build]]]:
                pending: list[Revision[Build]] = []
                yield pending
                source.rows.extend(pending)

            async def write() -> None:
                async with feed.write(transaction) as pending:
                    revision = len(source.rows) + 1
                    await asyncio.sleep(0)
                    pending.append(
                        Revision[Build](
                            key=str(revision), revision=revision, value=Build(status="done")
                        )
                    )
                    assert engine.watermark == revision - 1

            with pytest.raises(RuntimeError):
                async with feed.write(transaction) as pending:
                    pending.append(Revision[Build](key="x", revision=1, value=None))
                    raise RuntimeError("rollback")
            assert not source.rows and engine.watermark == 0
            async with asyncio.timeout(5):
                await asyncio.gather(*(write() for _ in range(12)))
            assert engine.watermark == len(source.rows) == 12
            assert await feed.drain() == 0

    asyncio.run(check())


@pytest.mark.unit
@pytest.mark.parametrize("positions", [(2, 1), (1, 1), (1, 2, 3, 4)])
def test_invalid_page_never_commits(positions: tuple[int, ...]) -> None:
    async def check() -> None:
        class Broken:
            async def read_after(self, mark: int, limit: int) -> tuple[Revision[Build], ...]:
                return tuple(Revision[Build](key=str(i), revision=i, value=None) for i in positions)

        async with open_projection(Badge) as engine:
            with pytest.raises(RevisionConflict):
                await ChangeFeed(engine, Broken(), badge, batch_size=2).drain()
            assert engine.watermark == 0

    asyncio.run(check())


@pytest.mark.integration
@pytest.mark.parametrize(
    "kind",
    [
        "sqlite",
        pytest.param("postgresql", marks=pytest.mark.database),
        pytest.param("mysql", marks=pytest.mark.database),
    ],
)
def test_failure_boundaries(kind: str, tmp_path: Path) -> None:
    import os
    from unittest.mock import patch
    from uuid import uuid4

    from pydantic import SecretStr

    from projection_kit import Server

    if kind == "sqlite":
        settings = Settings(backend=SQLite(path=str(tmp_path / "projection.db")))
    else:
        url = os.getenv("PG_TEST_URL" if kind == "postgresql" else "MYSQL_TEST_URL")
        if not url:
            pytest.skip("requires disposable server")
        settings = Settings(
            backend=Server(
                kind="postgresql" if kind == "postgresql" else "mysql",
                url=SecretStr(url),
                partition=uuid4().hex,
            )
        )

    async def check() -> None:
        source = Inventory()
        scope = Scope(reader="alice", topics=frozenset({"ci"}), policy_version="1")
        source.rows = [Revision[Build](key="42", revision=1, value=Build(status="running"))]
        async with open_projection(Badge, settings, initialize=True) as engine:
            feed = ChangeFeed(engine, source, badge)
            assert await feed.drain() == 1
            before = (await anext(engine.catchup(scope))).through
            source.rows.append(
                Revision[Build](key="42", revision=3, value=Build(status="running", internal=4))
            )
            assert await feed.drain() == 0
            assert engine.watermark == 3
            assert (await anext(engine.catchup(scope, before))).through == before
            source.rows.append(Revision[Build](key="42", revision=4, value=Build(status="done")))
            with (
                patch.object(engine, "commit", side_effect=RuntimeError("before commit")),
                pytest.raises(RuntimeError, match="before commit"),
            ):
                await feed.drain()
            assert engine.watermark == 3
        async with open_projection(Badge, settings) as engine:
            assert engine.watermark == 3
            with (
                patch.object(engine, "_publish", side_effect=RuntimeError("after commit")),
                pytest.raises(RuntimeError, match="after commit"),
            ):
                await ChangeFeed(engine, source, badge).drain()
            with pytest.raises(WriterUnavailable):
                await anext(engine.catchup(scope, before))
            with pytest.raises(WriterUnavailable):
                await engine.commit([])
        async with open_projection(Badge, settings) as engine:
            feed = ChangeFeed(engine, source, badge)
            assert engine.watermark == 4
            assert await feed.drain() == 0
            replay = await anext(engine.catchup(scope, before))
            assert replay.start == before.seq and replay.through.seq == before.seq + 1
            assert replay.upserts[0].value.status == "done"
            source.rows.append(Revision[Build](key="42", revision=5, value=None))
            assert await feed.drain() == 1
            assert (await anext(engine.catchup(scope, replay.through))).removes == ("42",)

    asyncio.run(check())


@pytest.mark.integration
def test_external_feed_recovers_then_polls_and_stops() -> None:
    async def check() -> None:
        started = asyncio.Event()
        stopped = asyncio.Event()

        class External(Inventory):
            async def read_after(self, mark: int, limit: int) -> tuple[Revision[Build], ...]:
                if not mark:
                    return await super().read_after(mark, limit)
                started.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    stopped.set()
                raise AssertionError("expected cancellation")

        async with asyncio.timeout(5), open_projection(Badge) as engine:
            source = External()
            source.rows.append(Revision[Build](key="1", revision=1, value=Build(status="done")))
            async with ChangeFeed(engine, source, badge, interval=0.01).running():
                assert engine.watermark == 1
                await started.wait()
            assert stopped.is_set()

    asyncio.run(check())


@pytest.mark.integration
def test_duplicate_across_batch_boundary_does_not_skip_a_record() -> None:
    async def check() -> None:
        source = Inventory()
        source.rows = [
            Revision[Build](key=k, revision=1, value=Build(status="done")) for k in ("a", "b")
        ]
        async with open_projection(Badge) as engine:
            with pytest.raises(RevisionConflict):
                await ChangeFeed(engine, source, badge, batch_size=1).drain()
            assert engine.watermark == 0

    asyncio.run(check())


@pytest.mark.integration
def test_cancellation_between_pages_resumes_after_committed_batch() -> None:
    async def check() -> None:
        source = Inventory()
        source.rows = [
            Revision[Build](key=str(i), revision=i, value=Build(status="done")) for i in range(1, 6)
        ]
        async with open_projection(Badge) as engine:
            feed = ChangeFeed(engine, source, badge, batch_size=2, max_batches_per_scan=1)
            task = asyncio.create_task(feed.drain())
            asyncio.get_running_loop().call_soon(task.cancel)
            with pytest.raises(asyncio.CancelledError):
                await task
            assert engine.watermark == 2
            assert await feed.drain() == 3
            assert engine.watermark == 5

    asyncio.run(check())


@pytest.mark.integration
def test_busy_source_starts_and_resumes_from_the_last_full_batch() -> None:
    async def check() -> None:
        resumed = asyncio.Event()

        class Busy:
            async def read_after(self, mark: int, limit: int) -> tuple[Revision[Build], ...]:
                if mark == 4:
                    resumed.set()
                return tuple(
                    Revision[Build](key=str(i), revision=i, value=Build(status="done"))
                    for i in range(mark + 1, mark + limit + 1)
                )

        async with asyncio.timeout(3), open_projection(Badge) as engine:
            with pytest.raises(ValueError, match="max_batches_per_scan"):
                ChangeFeed(engine, Busy(), badge, max_batches_per_scan=0)
            feed = ChangeFeed(
                engine, Busy(), badge, batch_size=2, max_batches_per_scan=2, interval=0.01
            )
            async with feed.running():
                assert engine.watermark == 4
                await resumed.wait()
                assert engine.watermark >= 6

    asyncio.run(check())
