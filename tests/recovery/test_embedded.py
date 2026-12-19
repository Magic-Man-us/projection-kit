"""Embedded checkpoints share replica repair state and preserve reader bindings."""

import asyncio
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

import pytest

from examples.tickets import Ticket, edit
from projection_kit import Observation, Scope
from projection_kit.publication.engine import Engine
from projection_kit.publication.snapshots import Checkpoint, SnapshotProjection
from projection_kit.storage.journal import Journal
from tests.support.merkle_reference import tree_from_rows

pytestmark = pytest.mark.integration


def test_embedded_checkpoint(tmp_path: Path) -> None:
    async def exercise() -> None:
        scope = Scope(reader="a", policy_version="1", topics=frozenset({"payments"}))
        path = str(tmp_path / "views")
        with closing(Journal(Ticket, path)) as journal:
            owner = Engine(journal, chunk_size=1)
            first = edit("a", 1, "open")
            second = edit("b", 2, "closed")
            assert first.row and second.row
            rows = [first.row, second.row]
            await owner.commit([first, second, edit("c", 3, "open", "sales")], 3)
            point = await owner.checkpoint(scope)
            assert point is not None
            assert point.row_count == 2 and point.root == tree_from_rows(rows).root
            assert await point.verify(rows=reversed(rows), through=point.cursor)
            with pytest.raises(ValueError, match="root"):
                Checkpoint.model_validate({**point.model_dump(), "root": "invalid"})
            assert not await point.verify(rows=rows[:1], through=point.cursor)
            with pytest.raises(ValueError, match="duplicate"):
                await point.verify(rows=rows * 2, through=point.cursor)
            other = await owner.checkpoint(scope.model_copy(update={"reader": "b"}))
            assert other is not None
            assert other.root == point.root and other.cursor != point.cursor
            with pytest.raises(ValueError, match="cursor"):
                await point.verify(rows=rows, through=other.cursor)
            await owner.commit([], 4)
            marked = await owner.checkpoint(scope)
            assert marked is not None
            assert marked.cursor == point.cursor and marked.watermark == 4
            await owner.commit([Observation[Ticket](key="a", revision=5, row=None)], 5)
            latest = await owner.checkpoint(scope)
            assert latest is not None
            assert latest.root == tree_from_rows(rows[1:]).root
            assert point.root != latest.root
        with closing(Journal(Ticket, path)) as reopened:
            with patch.object(reopened, "rows", side_effect=AssertionError("full scan")):
                assert await Engine(reopened).checkpoint(scope) == latest

    asyncio.run(exercise())


def test_moving_checkpoint_and_visibility() -> None:
    from projection_kit.contracts.errors import ReplayError

    async def exercise() -> None:
        scope = Scope(reader="a", policy_version="1", topics=frozenset({"payments"}))
        with closing(Journal(Ticket)) as journal:
            owner = Engine(journal)
            await owner.commit([edit("a", 1, "open")], 1)
            original = journal._load_view

            async def move(key: str) -> tuple[str, str] | None:
                await owner.commit([], 2)
                return await original(key)

            with patch.object(journal, "_load_view", move), pytest.raises(ReplayError):
                await owner.checkpoint(scope)
            point = await owner.checkpoint(scope)
            assert point and point.watermark == 2
            await owner.commit([edit("a", 3, "open", "sales")], 3)
            empty = await owner.checkpoint(scope)
            assert empty and empty.row_count == 0 and empty.root != point.root
            assert await empty.verify(rows=[], through=empty.cursor)

    asyncio.run(exercise())


def test_collect_stages_complete_snapshot_and_delta() -> None:
    from collections.abc import AsyncGenerator, Callable

    from projection_kit.contracts.errors import ReplayError
    from projection_kit.contracts.models import Frame

    async def exercise() -> None:
        scope = Scope(reader="a", policy_version="1", topics=frozenset({"payments"}))
        with closing(Journal(Ticket)) as journal:
            owner = Engine(journal, chunk_size=1)
            await owner.commit([edit("a", 1, "open"), edit("b", 2, "open")], 2)
            frames = [frame async for frame in owner.catchup(scope)]
            snapshot = await owner.collect(scope)
            assert snapshot.chunk is None and snapshot.start is None
            assert {row.key for row in snapshot.upserts} == {"a", "b"}

            def transfer(
                invalid: list[Frame[Ticket]],
            ) -> Callable[..., AsyncGenerator[Frame[Ticket]]]:

                async def broken(*args: object) -> AsyncGenerator[Frame[Ticket]]:
                    for item in invalid:
                        yield item

                return broken

            future = snapshot.through.model_copy(update={"seq": owner.head + 1})
            for invalid in (
                frames[:1],
                frames[1:],
                frames[::-1],
                frames + frames,
                [snapshot.model_copy(update={"through": future})],
            ):
                with patch.object(owner, "catchup", transfer(invalid)), pytest.raises(ReplayError):
                    await SnapshotProjection.collect(owner, scope)
                with (
                    patch.object(owner, "_snapshot_frames", transfer(invalid)),
                    pytest.raises(ReplayError),
                ):
                    await owner.checkpoint(scope)
            point = await owner.checkpoint(scope)
            assert point and point.row_count == 2
            await owner.commit([edit("b", 3, "open", "sales")], 3)
            with patch.object(owner, "catchup", transfer(frames)), pytest.raises(ReplayError):
                await SnapshotProjection.collect(owner, scope)
            delta = await owner.collect(scope, snapshot.through)
            assert delta.start == snapshot.through.seq and delta.removes == ("b",)
            await owner.commit([edit("b", 4, "returned")], 4)
            second = await owner.collect(scope, delta.through)
            replay = [delta, second]
            with patch.object(owner, "catchup", transfer(replay)):
                combined = await SnapshotProjection.collect(owner, scope, snapshot.through)
                assert combined == owner.sync(scope, snapshot.through)
            wrong = second.through.model_copy(update={"binding": "other"})
            for invalid in (
                replay[:1],
                replay[1:],
                [delta, delta, second],
                [delta, second.model_copy(update={"through": wrong})],
                [delta, owner.sync(scope)],
                [*replay, second],
            ):
                with patch.object(owner, "catchup", transfer(invalid)), pytest.raises(ReplayError):
                    await SnapshotProjection.collect(owner, scope, snapshot.through)
            changed = scope.model_copy(update={"policy_version": "2"})
            replaced = await owner.collect(changed, snapshot.through)
            assert replaced.start is None and len(replaced.upserts) == 2

    asyncio.run(exercise())


def test_verify_joins_cancelled_iterator() -> None:
    from collections.abc import Generator
    from threading import Event

    from projection_kit import Row

    async def exercise() -> None:
        scope = Scope(reader="a", policy_version="1", topics=frozenset({"payments"}))
        with closing(Journal(Ticket)) as journal:
            owner = Engine(journal)
            await owner.commit([edit("a", 1, "open")])
            point = await owner.checkpoint(scope)
            assert point
            row = owner.sync(scope).upserts[0]
            loop = asyncio.get_running_loop()
            entered = asyncio.Event()
            release = Event()
            resumed = Event()

            def source() -> Generator[Row[Ticket]]:
                loop.call_soon_threadsafe(entered.set)
                assert release.wait(5)
                yield row
                resumed.set()

            with closing(source()) as rows:
                task = asyncio.create_task(point.verify(rows=rows, through=point.cursor))
                try:
                    await asyncio.wait_for(entered.wait(), 5)
                    for _ in range(2):
                        task.cancel()
                        await asyncio.sleep(0)
                        assert not task.done()
                finally:
                    release.set()
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(task, 5)
                assert not resumed.is_set()

    asyncio.run(exercise())


def test_embedded_collection_uses_direct_materialization() -> None:
    async def exercise() -> None:
        scope = Scope(reader="a", policy_version="1", topics=frozenset({"payments"}))
        with closing(Journal(Ticket)) as journal:
            owner = Engine(journal, chunk_size=1)
            await owner.commit([edit("a", 1, "open"), edit("b", 1, "open")])
            with patch(
                "projection_kit.publication.engine.TemporaryFile", side_effect=AssertionError
            ):
                snapshot = await owner.collect(scope)
                assert snapshot == owner.sync(scope)
                await owner.commit([edit("a", 2, "closed"), edit("b", 2, "open", "sales")])
                assert await owner.collect(scope, snapshot.through) == owner.sync(
                    scope, snapshot.through
                )

    asyncio.run(exercise())


@pytest.mark.parametrize("limit", ["MAX_ROWS", "MAX_STORAGE"])
def test_checkpoint_and_stream_respect_the_same_seed_limit(limit: str) -> None:
    from projection_kit.recovery.bootstrap import prime

    async def exercise() -> None:
        scope = Scope(reader="a", policy_version="1", topics=frozenset({"payments"}))
        with closing(Journal(Ticket)) as journal:
            owner = Engine(journal, chunk_size=1)
            await owner.commit([edit("a", 1, "open"), edit("b", 1, "open")])
            pages = [page async for page in owner.catchup(scope)]
            budget = (
                1
                if limit == "MAX_ROWS"
                else len(pages[0].model_dump_json(round_trip=True).encode())
            )
            with patch(f"projection_kit.recovery.bootstrap.{limit}", budget):
                assert await owner.checkpoint(scope) is None
                stream = prime(owner, scope, owner.catchup(scope), typed=True)
                assert {row.key async for page in stream for row in page.upserts} == {"a", "b"}
                assert await owner.checkpoint(scope) is None
            assert await owner.checkpoint(scope) is not None

    asyncio.run(exercise())


def test_cold_checkpoint_skips_spooling_and_warm_saves_retry() -> None:
    from projection_kit.contracts.errors import StorageError

    async def exercise() -> None:
        scope = Scope(reader="a", policy_version="1", topics=frozenset({"payments"}))
        with closing(Journal(Ticket)) as journal:
            owner = Engine(journal, chunk_size=1)
            owner.apply([edit("a", 1, "open"), edit("b", 1, "open")])
            with (
                patch(
                    "projection_kit.publication.engine.TemporaryFile", side_effect=AssertionError
                ),
                patch.object(journal, "_save_view", side_effect=StorageError("offline")),
            ):
                first = await owner.checkpoint(scope)
                assert first and first.row_count == 2
            with patch.object(journal, "_save_view", wraps=journal._save_view) as save:
                assert await owner.checkpoint(scope) == first
                assert await owner.checkpoint(scope) == first
                assert save.await_count == 1
                owner.apply([], 2)
                marked = await owner.checkpoint(scope)
                assert marked and marked.watermark == 2 and save.await_count == 1
                owner.apply([edit("b", 2, "closed")])
                latest = await owner.checkpoint(scope)
                assert latest and latest.root != first.root
                assert await owner.checkpoint(scope) == latest
                assert save.await_count == 2

    asyncio.run(exercise())


def test_checkpoint_save_cannot_mark_a_newer_head_persisted() -> None:
    from projection_kit.contracts.errors import ReplayError

    async def exercise() -> None:
        scope = Scope(reader="a", policy_version="1", topics=frozenset({"payments"}))
        with closing(Journal(Ticket)) as journal:
            owner = Engine(journal)
            owner.apply([edit("a", 1, "open")])
            save = journal._save_view

            async def move(key: str, seq: int, payload: str) -> None:
                owner.apply([edit("a", 2, "closed")])
                await save(key, seq, payload)

            with patch.object(journal, "_save_view", move), pytest.raises(ReplayError):
                await owner.checkpoint(scope)
            with patch.object(journal, "_save_view", wraps=save) as retry:
                point = await owner.checkpoint(scope)
                assert point and point.cursor.seq == 2
                assert await owner.checkpoint(scope) == point
                assert retry.await_count == 1

    asyncio.run(exercise())


def test_cancelled_checkpoint_joins_index_before_releasing_slot() -> None:
    from threading import Event

    from projection_kit.recovery.index import Index

    async def exercise() -> None:
        scope = Scope(reader="a", policy_version="1", topics=frozenset({"payments"}))
        with closing(Journal(Ticket)) as journal:
            owner = Engine(journal)
            owner.apply([edit("a", 1, "open")])
            entered, release = asyncio.Event(), Event()
            loop = asyncio.get_running_loop()

            build = Index.build

            def block(*args: object) -> Index:
                loop.call_soon_threadsafe(entered.set)
                assert release.wait(5)
                return build(scope, (), typed=True)

            with patch.object(Index, "build", side_effect=block):
                task = asyncio.create_task(owner.checkpoint(scope))
                try:
                    await asyncio.wait_for(entered.wait(), 5)
                    for _ in range(2):
                        task.cancel()
                        await asyncio.sleep(0)
                        assert not task.done() and owner._building_index
                    assert await owner.checkpoint(scope) is None
                finally:
                    release.set()
                    with pytest.raises(asyncio.CancelledError):
                        await task
            assert not owner._building_index and owner._repairs.get(scope, True) is None
            assert await owner.checkpoint(scope)

    asyncio.run(exercise())


def test_final_page_releases_prior_rows_and_build_slot() -> None:
    import weakref
    from contextlib import aclosing

    from projection_kit.recovery.bootstrap import prime

    async def exercise() -> None:
        scope = Scope(reader="a", policy_version="1", topics=frozenset({"payments"}))
        with closing(Journal(Ticket)) as journal:
            owner = Engine(journal, chunk_size=1)
            owner.apply([edit("a", 1, "open"), edit("b", 1, "open")])
            async with aclosing(prime(owner, scope, owner.catchup(scope), True)) as stream:
                earlier = weakref.ref((await anext(stream)).upserts[0])
                assert (await anext(stream)).commit_cursor
                assert not owner._building_index
                assert earlier() is None
                assert await owner.checkpoint(scope.model_copy(update={"policy_version": "2"}))

    asyncio.run(exercise())


def test_loop_shutdown_joins_owned_thread() -> None:
    from threading import Event

    from projection_kit.synchronization.tasks import run_owned

    closed = Event()
    premature_close: list[bool] = []

    async def main() -> None:
        loop = asyncio.get_running_loop()
        ready = asyncio.Event()

        def read() -> None:
            loop.call_soon_threadsafe(ready.set)
            premature_close.append(closed.wait(0.2))

        async def owner() -> None:
            try:
                await run_owned(read)
            finally:
                closed.set()

        task = asyncio.create_task(owner())
        await ready.wait()
        assert not task.done()
        # Returning from main cancels all tasks, including any to_thread wrapper.

    asyncio.run(main())
    assert closed.is_set()
    assert premature_close == [False]
