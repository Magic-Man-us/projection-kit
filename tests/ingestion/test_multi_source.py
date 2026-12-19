import asyncio
import tempfile
import unittest
from collections.abc import Awaitable, Callable
from contextlib import aclosing, closing
from pathlib import Path
from typing import Self
from unittest.mock import AsyncMock, Mock, patch

import pytest
from pydantic import BaseModel, ValidationError, ValidationInfo, model_validator

from examples.multiple_sources import Impact, Product, demo
from examples.tickets import Fixture, Ticket, edit
from projection_kit import Observation, Page, Row, Scope
from projection_kit.configuration.writer import PollSettings
from projection_kit.contracts.errors import RevisionConflict, TransientSourceError
from projection_kit.contracts.models import Snapshot
from projection_kit.ingestion.polling import Poller, RequestSource, SnapshotPoller
from projection_kit.ingestion.registry import ProjectionRegistry
from projection_kit.ingestion.scheduling import run_polling
from projection_kit.publication.engine import Engine
from projection_kit.replica.sqlite import Replica
from projection_kit.storage.journal import Journal


def snapshot(revision: int, *keys: str) -> Snapshot[Ticket]:
    return Snapshot[Ticket](
        revision=revision,
        total=len(keys),
        rows=tuple(
            Row[Ticket](key=k, topics=frozenset({"team"}), value=Ticket(status="open"))
            for k in keys
        ),
    )


@pytest.mark.integration
class MultiSourceTests(unittest.IsolatedAsyncioTestCase):
    def job(self, scan: Callable[[], Awaitable[int]]) -> Poller[Ticket]:
        job = Poller[Ticket](Mock(generation="one"), AsyncMock())
        self.enterContext(patch.object(job, "scan", side_effect=scan))
        return job

    async def test_reject_unpaced_polling_override(self) -> None:
        class Unpaced(Poller[Ticket]):
            async def scan(self) -> int:
                return 0

        with self.assertRaisesRegex(TypeError, "Poller"):
            ProjectionRegistry().register("tickets", Unpaced(Mock(), AsyncMock()))

        # A direct callback may complete without awaiting any I/O. Its caller
        # must still get a chance to request cancellation after the first turn.
        calls = 0

        async def immediate() -> int:
            nonlocal calls
            calls += 1
            if calls > 1:
                raise AssertionError("callback starved its caller")
            return 0

        task = asyncio.create_task(run_polling(immediate))
        await asyncio.sleep(0)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(calls, 1)

    async def test_independent_poll_cancellation_is_terminal(self) -> None:
        from projection_kit import ProjectionError

        scans = 0

        async def scan() -> int:
            nonlocal scans
            scans += 1
            if scans == 1:
                return 0
            # A provider may return a cancelled future without cancelling its caller.
            future = asyncio.get_running_loop().create_future()
            future.cancel()
            await future
            return 0

        async with asyncio.timeout(2):
            with self.assertRaises(ExceptionGroup) as errors:
                async with self.job(scan).running():
                    await asyncio.Event().wait()
            self.assertIsInstance(errors.exception.exceptions[0], ProjectionError)
            for before_start in (True, False):
                registry = ProjectionRegistry()
                scans = 0
                job = self.job(scan)
                registry.register("source", job)
                async with registry.running():
                    worker = next(t for t in asyncio.all_tasks() if t.get_name() == "source")
                    if before_start:
                        worker.cancel()
                    await asyncio.wait({worker})
                    self.assertEqual(scans, 0 if before_start else 2)
                    self.assertIsInstance(registry.failures["source"], ProjectionError)

    async def test_cancellation_at_context_exit_is_reported(self) -> None:
        from projection_kit import ProjectionError

        interrupted = asyncio.Event()
        owner = asyncio.current_task()
        assert owner is not None

        async def scan() -> int:
            if asyncio.current_task() is owner:
                return 0
            interrupted.set()
            raise asyncio.CancelledError

        for before_start in (True, False):
            registry = ProjectionRegistry()
            registry.register("source", self.job(scan))
            async with asyncio.timeout(2), registry.running():
                if before_start:
                    next(t for t in asyncio.all_tasks() if t.get_name() == "source").cancel()
                else:
                    # The host resumes before the cancelled worker's done callback.
                    await interrupted.wait()
            self.assertIsInstance(registry.failures["source"], ProjectionError)

        # Exit before the callback, during failure delivery and after propagation.
        for turns in range(4):
            interrupted.clear()
            async with asyncio.timeout(2):
                with self.assertRaises(ExceptionGroup) as errors:
                    async with self.job(scan).running():
                        await interrupted.wait()
                        for _ in range(turns):
                            await asyncio.sleep(0)
                self.assertIsInstance(errors.exception.exceptions[0], ProjectionError)
                self.assertEqual(owner.cancelling(), 0)

    async def test_joint_host_and_worker_cancellation_is_shutdown(self) -> None:
        started = asyncio.Event()
        registry = ProjectionRegistry()

        async def scan() -> int:
            started.set()
            await asyncio.Event().wait()
            return 0

        async def serve() -> None:
            async with registry.running():
                await asyncio.Event().wait()

        registry.register("source", self.job(scan))
        async with asyncio.timeout(2):
            host = asyncio.create_task(serve())
            await started.wait()
            worker = next(t for t in asyncio.all_tasks() if t.get_name() == "source")
            worker.cancel()
            host.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await host
        self.assertEqual(registry.failures, {})

    async def test_worker_and_host_failures_are_preserved(self) -> None:
        started = asyncio.Event()
        host_error = LookupError("host")
        worker_error = RuntimeError("worker")

        async def run(**kwargs: object) -> None:
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                raise worker_error

        job = self.job(AsyncMock(return_value=0))
        async with asyncio.timeout(2):
            with self.assertRaises(ExceptionGroup) as errors, patch.object(job, "run", run):
                async with job.running():
                    await started.wait()
                    raise host_error
            self.assertCountEqual(errors.exception.exceptions, [worker_error, host_error])
            with self.assertRaises(LookupError) as caught:
                async with ProjectionRegistry().running():
                    raise host_error
            self.assertIs(caught.exception, host_error)

    def test_sdk_requires_concrete_response_before_dispatch(self) -> None:
        send = AsyncMock()
        with self.assertRaisesRegex(TypeError, "response"):
            RequestSource(
                request=lambda *_: Ticket(status="open"),
                send=send,
                response=BaseModel,
                page=lambda _: Page[Ticket](observations=()),
            )
        send.assert_not_called()

    async def test_sdk_preserves_validated_cursor_and_respects_revalidation(self) -> None:
        class Results(BaseModel):
            cursor: str

            @model_validator(mode="after")
            def normalize(self) -> Self:
                self.cursor = "page/" + self.cursor
                return self

        class Always(Results, revalidate_instances="always"):
            pass

        class Subclasses(Results, revalidate_instances="subclass-instances"):
            pass

        class Child(Subclasses):
            pass

        for model, returned, revalidate in (
            (Results, Results, False),
            (Results, Child, False),
            (Always, Always, True),
            (Subclasses, Subclasses, False),
            (Subclasses, Child, True),
        ):
            with self.subTest(model=model, returned=returned):
                result = returned(cursor="two")
                source = RequestSource(
                    request=lambda *_: Ticket(status="open"),
                    send=AsyncMock(return_value=result),
                    response=model,
                    page=lambda item: Page[Ticket](observations=(), next_token=item.cursor),
                )
                if revalidate:
                    result.cursor = "two"
                page = await source.fetch(0, 10, None)
                self.assertEqual(page.next_token, "page/two")
                self.assertEqual(result.cursor, "two" if revalidate else "page/two")

    async def test_explicit_revalidation_isolates_nested_sdk_records(self) -> None:
        class Item(BaseModel):
            count: int

            @model_validator(mode="after")
            def increment(self) -> Self:
                self.count += 1
                return self

        class Results(BaseModel, revalidate_instances="always"):
            item: Item

        cached = Results.model_validate({"item": {"count": 0}})
        source = RequestSource(
            request=lambda *_: Ticket(status="open"),
            send=AsyncMock(return_value=cached),
            response=Results,
            page=lambda result: Page[Ticket](observations=(), next_token=str(result.item.count)),
        )
        for _ in range(2):
            self.assertEqual((await source.fetch(0, 10, None)).next_token, "2")
            self.assertEqual(cached.item.count, 1)
            row = Row[Results](key="a", topics=frozenset(), value=cached)
            self.assertEqual(row.value.item.count, 2)
            self.assertEqual(cached.item.count, 1)

    async def test_cached_sdk_record_survives_partial_window_replay(self) -> None:
        class Item(BaseModel):
            name: str

            @model_validator(mode="after")
            def normalize(self, info: ValidationInfo) -> Self:
                if info.mode == "python":
                    self.name = "src/" + self.name
                return self

        class Search(BaseModel):
            cursor: str | None

        class Results(BaseModel):
            items: tuple[Item, ...]
            cursor: str | None

        cached = Results.model_validate({"items": [{"name": "a"}], "cursor": "more"})
        fail = True

        async def send(request: Search) -> Results:
            if request.cursor is None:
                return cached
            if fail:
                raise TimeoutError
            return Results(items=(), cursor=None)

        def page(result: Results) -> Page[Item]:
            return Page[Item](
                observations=tuple(
                    Observation[Item](
                        key="a",
                        revision=1,
                        row=Row[Item](key="a", topics=frozenset({"items"}), value=item),
                    )
                    for item in result.items
                ),
                next_token=result.cursor,
            )

        source = RequestSource(
            request=lambda start, end, cursor: Search(cursor=cursor),
            send=send,
            response=Results,
            page=page,
        )
        with closing(Journal(Item)) as journal:
            poller = Poller(Engine(journal), source, settings=PollSettings(interval=0.001))
            with self.assertRaises(TimeoutError):
                await poller.scan()
            self.assertEqual(poller.engine.watermark, 0)
            self.assertEqual(journal.head, 1)
            self.assertEqual(cached.items[0].name, "src/a")
            fail = False
            self.assertEqual(await poller.scan(), 0)
            self.assertGreater(poller.engine.watermark, 0)
            self.assertEqual(journal.head, 1)
            self.assertEqual(cached.items[0].name, "src/a")
            self.assertEqual([row.value.name for row in journal.rows()], ["src/a"])

    async def test_sdk_request_response_and_bad_continuation(self) -> None:
        class Search(BaseModel):
            start: int
            end: int
            cursor: str | None

        class Results(BaseModel):
            items: list[Product]
            cursor: str | None

        calls: list[Search] = []
        invalid = True

        async def send(req: Search) -> Results:
            calls.append(req)
            if req.cursor and invalid:
                return AsyncMock()  # Deliberately violate the client contract.
            return Results(
                items=[Product(name=req.cursor or "one")], cursor=None if req.cursor else "two"
            )

        def page(result: Results) -> Page[Product]:
            return Page[Product](
                observations=tuple(
                    Observation[Product](
                        key=item.name,
                        revision=1,
                        row=Row[Product](key=item.name, topics=frozenset({"items"}), value=item),
                    )
                    for item in result.items
                ),
                next_token=result.cursor,
            )

        broken = RequestSource(
            request=Mock(return_value={}), send=send, response=Results, page=page
        )
        with self.assertRaisesRegex(TypeError, "request"):
            await broken.fetch(0, 10, None)
        self.assertEqual(calls, [])

        source = RequestSource(
            request=lambda start, end, cursor: Search(start=start, end=end, cursor=cursor),
            send=send,
            response=Results,
            page=page,
        )
        with closing(Journal(Product)) as journal:
            poller = Poller(Engine(journal), source, settings=PollSettings(interval=0.001))
            with self.assertRaises(ValidationError):
                await poller.scan()
            self.assertEqual(poller.engine.watermark, 0)
            self.assertEqual(calls[1], calls[0].model_copy(update={"cursor": "two"}))
            invalid = False
            await poller.scan()
            self.assertCountEqual([r.key for r in journal.rows()], ["one", "two"])
            self.assertEqual(journal.head, 2)

    async def test_only_modified_products_are_written_and_replayed(self) -> None:
        source = AsyncMock()
        scope = Scope(reader="a", policy_version="1", topics=frozenset({"products"}))
        rows = [
            Row[Product](key=str(i), topics=scope.topics, value=Product(name=str(i)))
            for i in range(600)
        ]
        with closing(Journal(Product)) as journal:
            engine = Engine(journal)
            poller = SnapshotPoller(engine, source, interval=0.001)
            source.fetch_snapshot.return_value = Snapshot[Product](
                revision=1, total=600, rows=tuple(rows)
            )
            self.assertEqual(await poller.scan(), 600)
            cursor = engine.sync(scope).through
            rows[42] = Row[Product](key="42", topics=scope.topics, value=Product(name="Renamed"))
            source.fetch_snapshot.return_value = Snapshot[Product](
                revision=2, total=600, rows=tuple(rows)
            )
            initial = journal.db.total_changes
            self.assertEqual(await poller.scan(), 1)
            # One current row, one history record, one durable checkpoint.
            self.assertEqual(journal.db.total_changes - initial, 3)
            delta = engine.sync(scope, cursor)
            self.assertEqual(delta.upserts, (rows[42],))
            self.assertFalse(delta.removes)

    async def test_complete_snapshot_restart_and_deletions(self) -> None:
        source = AsyncMock()
        scope = Scope(reader="a", policy_version="1", topics=frozenset({"team"}))
        with tempfile.TemporaryDirectory() as folder, closing(Replica(Ticket)) as replica:
            path = str(Path(folder) / "journal.db")
            with closing(Journal(Ticket, path)) as journal:
                engine = Engine(journal)
                source.fetch_snapshot.return_value = snapshot(10, "one", "two")
                poll = SnapshotPoller(engine, source, interval=0.001)
                self.assertEqual(await poll.scan(), 2)
                replica.apply(engine.sync(scope))
                self.assertEqual(await poll.scan(), 0)
                self.assertEqual(engine.head, 2)
            with closing(Journal(Ticket, path)) as journal:
                engine = Engine(journal)
                poll = SnapshotPoller(engine, source, interval=0.001)
                for bad in (snapshot(9, "x"), snapshot(10, "one")):
                    source.fetch_snapshot.return_value = bad
                    with self.assertRaises(RevisionConflict):
                        await poll.scan()
                self.assertEqual(engine.watermark, 10)
                source.fetch_snapshot.return_value = snapshot(11, "two", "three")
                self.assertEqual(await poll.scan(), 2)
                delta = engine.sync(scope, replica.cursor)
                self.assertEqual(delta.removes, ("one",))
                self.assertEqual([r.key for r in delta.upserts], ["three"])
                replica.apply(delta)
                self.assertIsNone(replica.get("one"))
                source.fetch_snapshot.return_value = snapshot(12)
                self.assertEqual(await poll.scan(), 2)
                self.assertEqual(list(journal.rows()), [])

    async def test_failed_or_partial_inventory_never_deletes(self) -> None:
        source = AsyncMock()
        with closing(Journal(Ticket)) as journal:
            engine = Engine(journal)
            engine.apply([edit("keep", 1, "open")], 1)
            poll = SnapshotPoller(engine, source, interval=0.001)
            source.fetch_snapshot.side_effect = TransientSourceError("page two unavailable")
            with self.assertRaises(TransientSourceError):
                await poll.scan()
            source.fetch_snapshot.side_effect = None
            first = snapshot(2, "keep").rows[0]
            for incomplete in ((), (first,), (first, first)):
                source.fetch_snapshot.return_value = {"revision": 2, "total": 2, "rows": incomplete}
                with self.assertRaises(ValidationError):
                    await poll.scan()
            self.assertEqual((engine.watermark, engine.head), (1, 1))
            self.assertEqual([r.key for r in journal.rows()], ["keep"])

    async def test_registry_isolates_terminal_failure_and_stops_siblings(self) -> None:
        broken = AsyncMock()
        failed = asyncio.Event()

        async def conflict() -> None:
            failed.set()
            raise RevisionConflict("bad revision")

        broken.fetch_snapshot.side_effect = conflict
        healthy = Fixture()
        with closing(Journal(Ticket)) as a, closing(Journal(Ticket)) as b:
            registry = ProjectionRegistry()
            poll = Poller(Engine(a), healthy, settings=PollSettings(interval=0.002))
            registry.register("healthy", poll)
            registry.register("broken", SnapshotPoller(Engine(b), broken))
            with self.assertRaises(ValueError):
                registry.register("duplicate", Poller(Engine(a), healthy))
            with self.assertRaises(ValueError):
                registry.register("healthy", poll)
            async with asyncio.timeout(2), registry.running():
                with self.assertRaises(RuntimeError):
                    registry.register("late", poll)
                await failed.wait()
                self.assertIsInstance(registry.failures["broken"], RevisionConflict)
                scope = Scope(reader="a", policy_version="1", topics=frozenset({"payments"}))
                async with aclosing(poll.engine.watch(scope)) as stream:
                    async for frame in stream:
                        if frame.through.seq == 4:
                            healthy.rows[0] = edit("T1", 10, "resolved")
                        elif frame.through.seq == 5:
                            break
            self.assertEqual((a.head, b.head), (5, 0))
            self.assertFalse(any(task.get_name() == "healthy" for task in asyncio.all_tasks()))

    async def test_incident_resolution_recomputes_local_join(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            first, second = await demo(Path(folder))
            self.assertEqual(first, [Impact(ticket="t1", product="Delivery", incident="i1")])
            self.assertEqual(second, [])
