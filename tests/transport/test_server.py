"""Public HTTP contract tests. Real database tests use PG_TEST_URL and MYSQL_TEST_URL."""

import asyncio
import json
import os
import sqlite3
import tempfile
import unittest
from collections.abc import AsyncIterator, Callable
from contextlib import aclosing, asynccontextmanager, closing
from functools import partial
from pathlib import Path
from typing import BinaryIO
from unittest.mock import AsyncMock, patch
from uuid import UUID, uuid4

import httpx
import pytest
from pydantic import BaseModel, ValidationError
from sqlalchemy import select, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.pool import PoolProxiedConnection

from examples.tickets import Ticket, edit
from projection_kit import Observation, Row, Scope
from projection_kit.configuration.timing import StreamSettings
from projection_kit.contracts.errors import (
    ReplayError,
    RevisionConflict,
    StorageError,
    WriterUnavailable,
)
from projection_kit.contracts.models import Frame, Snapshot
from projection_kit.contracts.wire import ResponseEnvelope
from projection_kit.ingestion.polling import SnapshotPoller
from projection_kit.merkle.fingerprint import fingerprint
from projection_kit.publication.batch import Batch
from projection_kit.publication.engine import Engine
from projection_kit.replica.sqlite import Replica
from projection_kit.storage.journal import Journal
from projection_kit.storage.server import database, history, install, rows
from projection_kit.storage.sql import _SqlProjection, writer
from projection_kit.synchronization.receipts import valid
from projection_kit.transport.api import create_app, create_multiplex_app
from projection_kit.transport.channels import channel
from projection_kit.transport.sse import EventEncoder
from tests.support.host import identify
from tests.support.merkle_reference import tree_from_rows


class Filter(BaseModel):
    team: str


def grants() -> Scope:
    return Scope(reader="A", topics=frozenset({"payments"}), policy_version="1")


@pytest.mark.integration
class ApiTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        # Fixed synthetic generation and signing key for the v0.5.0 replay fixture.
        with patch("projection_kit.storage.journal.uuid4", return_value=UUID(int=0)):
            journal = Journal(Ticket)
        self.addCleanup(journal.close)
        self.engine = Engine(journal)
        self.engine.apply([edit("T1", 1, "open"), edit("secret", 1, "private", "restricted")])
        self.granted = True
        self.app = create_app(
            self.engine, Filter, self.authorize, identify=identify, signing_key=b"k" * 32
        )
        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=self.app), base_url="http://test"
        )
        self.addAsyncCleanup(self.client.aclose)
        self.body = {"request_id": "first", "data": {"team": "payments"}, "live": False}
        self.headers = {"Authorization": "Bearer correct"}

    async def authorize(self, credential: str, query: Filter) -> Scope | None:
        if self.granted and credential == "correct" and query.team == "payments":
            return grants()
        return None

    async def test_http_error_keeps_host_retry_headers(self) -> None:
        from fastapi import HTTPException

        async def limited() -> str:
            raise HTTPException(
                429,
                detail="private",
                headers={
                    "Retry-After": "12",
                    "cache-control": "public",
                    "content-length": "999",
                    "Content-Type": "text/plain",
                },
            )

        self.app.dependency_overrides[identify] = limited
        response = await self.client.post("/v1/sync", json=self.body)
        assert response.status_code == 429
        assert response.headers["retry-after"] == "12"
        assert response.headers["cache-control"] == "no-store"
        assert response.headers["content-type"] == "application/json"
        assert int(response.headers["content-length"]) == len(response.content)
        assert "private" not in response.text

    async def test_http_factories_accept_only_stream_settings(self) -> None:
        factories: tuple[Callable[..., object], ...] = (
            partial(create_app, self.engine, Filter, self.authorize),
            partial(
                create_multiplex_app, [channel("tickets", self.engine, Filter, self.authorize)]
            ),
        )
        for factory in factories:
            register = partial(factory, identify=identify, signing_key=b"k" * 32)
            with self.assertRaisesRegex(TypeError, "heartbeat"):
                register(heartbeat=5)
            for invalid in (None, {"heartbeat": 5}):
                with self.assertRaisesRegex(TypeError, "StreamSettings"):
                    register(timing=invalid)
            register(timing=StreamSettings(heartbeat=5))

    async def test_bare_query_rejected_at_registration(self) -> None:
        async def grant(principal: str, query: BaseModel) -> Scope:
            return grants()

        with self.assertRaisesRegex(TypeError, "query"):
            channel("tickets", self.engine, BaseModel, grant)

    async def test_host_identity_without_bearer_scheme(self) -> None:
        from fastapi import Request

        async def principal(request: Request) -> str | None:
            return "correct" if request.cookies.get("host") == "active" else None

        app = create_app(
            self.engine,
            Filter,
            self.authorize,
            identify=principal,
            signing_key=os.urandom(32),
        )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as http:
            rejected = await http.post("/v1/sync", json=self.body, headers=self.headers)
            self.assertEqual(rejected.status_code, 401)
            http.cookies.set("host", "active")
            response = await http.post("/v1/sync", json=self.body)
            self.assertEqual(response.status_code, 200)
            self.assertNotIn("securitySchemes", app.openapi()["components"])

    async def test_request_response_and_resume(self) -> None:
        response = await self.client.post("/v1/sync", json=self.body, headers=self.headers)
        self.assertEqual(response.status_code, 200)
        self.assertNotIn("secret", response.text)
        self.assertEqual(response.text.splitlines()[0], "event: projection")
        first = ResponseEnvelope[Ticket].model_validate_json(response.text.splitlines()[1][6:])
        self.assertEqual(first.data.upserts[0].key, "T1")
        assert first.resume
        with tempfile.TemporaryDirectory() as root:
            path = str(Path(root) / "replica.db")
            with closing(Replica(Ticket, path)) as local:
                local.apply(first.data, resume=first.resume)
            with closing(Replica(Ticket, path)) as reopened:
                self.assertEqual(reopened.get("T1"), first.data.upserts[0])
                self.assertIsNone(reopened.get("secret"))
                receipt = reopened.resume
                assert receipt
                self.assertEqual(receipt, first.resume)
                # Captured from the v0.5.0 tag (a908e5d). Never sign this fixture
                # with the implementation under test.
                expected = {
                    "cursor": {
                        "binding": "8af655e3f279592505ee037d6ac9c9acd2601da8d0a7a721989fe30ff4e888a9",
                        "seq": 2,
                    },
                    "signature": "9cd6d14daf0e01c9423f543f5131480d0f2f7dbccfd1bcc996cd2b813568ab94",
                }
                resume = receipt.model_dump(mode="json")
                self.assertEqual(resume, expected)
        self.engine.apply([edit("T1", 2, "done")])
        response = await self.client.post(
            "/v1/sync", json={**self.body, "resume": resume}, headers=self.headers
        )
        next_frame = ResponseEnvelope[Ticket].model_validate_json(response.text.splitlines()[1][6:])
        self.assertEqual(next_frame.data.start, 2)
        self.assertEqual(next_frame.data.upserts[0].value.status, "done")
        resume["cursor"]["seq"] = 0
        rejected = await self.client.post(
            "/v1/sync", json={**self.body, "resume": resume}, headers=self.headers
        )
        self.assertEqual(rejected.status_code, 409)

    async def test_schema_upgrade_and_rollback(self) -> None:
        """Reopen copies of both stores using the v0.5.0 replay scenario."""

        class Extended(Ticket):
            priority: int = 0

        class Renamed(BaseModel):
            state: str

        class Retyped(BaseModel):
            status: int

        response = await self.client.post("/v1/sync", json=self.body, headers=self.headers)
        first = ResponseEnvelope[Ticket].model_validate_json(response.text.splitlines()[1][6:])
        assert first.resume
        source = self.engine.journal
        assert isinstance(source, Journal)
        with tempfile.TemporaryDirectory() as root:
            journal_path = Path(root) / "journal.db"
            replica_path = Path(root) / "replica.db"
            with closing(sqlite3.connect(journal_path)) as copy:
                source.db.backup(copy)
            with Replica(Ticket, replica_path) as local:
                local.apply(first.data, resume=first.resume)

            with (
                Journal(Extended, journal_path) as upgraded,
                Replica(Extended, replica_path) as view,
            ):
                expected = Extended(status="open")
                self.assertEqual(Engine(upgraded).sync(grants()).upserts[0].value, expected)
                row = view.get("T1")
                assert row
                self.assertEqual(row.value.priority, 0)
                self.assertEqual(view.resume, first.resume)

            for model in (Renamed, Retyped):
                with self.subTest(model=model.__name__):
                    with Journal(model, journal_path) as candidate:
                        with self.assertRaises(ValidationError):
                            list(candidate.rows())
                    with Replica(model, replica_path) as replica:
                        with self.assertRaises(ValidationError):
                            replica.get("T1")
                        self.assertEqual(replica.resume, first.resume)

            with Journal(Ticket, journal_path) as old, Replica(Ticket, replica_path) as restored:
                owner = Engine(old)
                self.assertEqual(restored.get("T1"), first.data.upserts[0])
                self.assertEqual(restored.resume, first.resume)
                self.assertEqual(owner.sync(grants(), restored.cursor).start, 2)
                changed = Scope(reader="B", topics=frozenset({"restricted"}), policy_version="2")
                frame = owner.sync(changed, restored.cursor)
                self.assertIsNone(frame.start)
                with self.assertRaises(ReplayError):
                    restored.apply(frame)
                restored.clear()
                self.assertIsNone(restored.resume)
                self.assertIsNone(restored.get("T1"))
                restored.apply(frame)
                self.assertIsNone(restored.get("T1"))
                self.assertIsNotNone(restored.get("secret"))

    async def test_deny_and_validate(self) -> None:
        denied = await self.client.post("/v1/sync", json=self.body)
        self.assertEqual(denied.status_code, 401)
        bad = await self.client.post(
            "/v1/sync", json={**self.body, "data": {"reader": "forged"}}, headers=self.headers
        )
        self.assertEqual(bad.status_code, 422)
        self.assertNotIn("forged", bad.text)
        self.granted = False
        denied = await self.client.post("/v1/sync", json=self.body, headers=self.headers)
        self.assertEqual(denied.status_code, 401)

    async def test_sync_required_fields(self) -> None:
        """Keep the typed endpoint models and required fields while allowing optional additions."""
        schema = self.app.openapi()
        models = schema["components"]["schemas"]
        operation = schema["paths"]["/v1/sync"]["post"]
        request = operation["requestBody"]["content"]["application/json"]["schema"]["anyOf"][0]
        response = operation["responses"]["200"]["content"]["text/event-stream"]["schema"]
        self.assertIn("Filter", request["$ref"])
        self.assertIn("Ticket", response["$ref"])
        for ref, required in (
            (request, {"request_id", "data"}),
            (response, {"request_id", "resume", "data"}),
        ):
            model = models[ref["$ref"].rsplit("/", 1)[-1]]
            self.assertEqual(set(model["required"]), required)
        self.assertEqual(set(models["Resume"]["required"]), {"cursor", "signature"})
        self.assertEqual(set(models["Cursor"]["required"]), {"binding", "seq"})

    async def test_revoked_before_first_frame(self) -> None:
        async def once(token: str, query: Filter) -> Scope | None:
            result = await self.authorize(token, query)
            self.granted = False
            return result

        app = create_app(self.engine, Filter, once, identify=identify, signing_key=os.urandom(32))
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            result = await client.post("/v1/sync", json=self.body, headers=self.headers)
        event, data = result.text.strip().splitlines()
        self.assertEqual(event, "event: error")
        error = json.loads(data.removeprefix("data: "))
        self.assertEqual(error["request_id"], "first")
        self.assertEqual(error["code"], "access_changed")
        self.assertIs(error["retryable"], False)
        self.assertNotIn("T1", result.text)


@asynccontextmanager
async def full_snapshot_queue(owner: _SqlProjection[Ticket]) -> AsyncIterator[asyncio.Event]:
    """Hold both spools with one build slot and signal when another reader waits."""
    other = grants().model_copy(update={"policy_version": "other"})
    async with (
        aclosing(owner.catchup(grants())) as first,
        aclosing(owner.catchup(other)) as second,
    ):
        await anext(first)
        await anext(second)
        assert owner._slots == 0
        queued = asyncio.Event()
        wait = owner._available.wait

        async def observe() -> bool:
            queued.set()
            return await wait()

        with patch.object(owner._available, "wait", observe):
            yield queued


@pytest.mark.integration
@pytest.mark.database
class SqlTests(unittest.IsolatedAsyncioTestCase):
    env = "PG_TEST_URL"

    async def asyncSetUp(self) -> None:
        if not os.environ.get(self.env):
            self.skipTest("set " + self.env + " to a disposable database")
        self.db = database(os.environ[self.env])
        self.addAsyncCleanup(self.db.dispose)
        self.name = uuid4().hex
        await install(self.db)
        self.replica = Replica(Ticket)
        self.addCleanup(self.replica.close)

    async def test_collect_pins_snapshot_after_waiting_for_capacity(self) -> None:
        async with (
            writer(Ticket, self.db, self.name, snapshot_limit=1, chunk_size=1) as owner,
            asyncio.timeout(5),
        ):
            assert isinstance(owner, _SqlProjection)
            await owner.commit([edit("a", 1, "open"), edit("b", 1, "open")])
            other = grants().model_copy(update={"topics": frozenset({"payments", "sales"})})
            async with full_snapshot_queue(owner) as queued:
                pending = asyncio.create_task(owner.collect(other))
                await queued.wait()
                await owner.commit([edit("c", 1, "open", "sales")])
            snapshot = await pending
            assert snapshot.through.seq == owner.head
            assert snapshot.through.binding == owner.binding(other)
            assert {row.key for row in snapshot.upserts} == {"a", "b", "c"}

    async def test_collect_combines_paged_replay(self) -> None:
        """Coalesce the last operation per key across journal and ring pages."""
        async with writer(Ticket, self.db, self.name, chunk_size=1, capacity=2) as owner:
            await owner.commit([edit("a", 1, "open"), edit("b", 1, "open")])
            initial = await owner.collect(grants())
            self.replica.apply(initial)
            await owner.commit([edit("a", 2, "closed"), edit("b", 2, "open", "sales")])
            middle = await owner.collect(grants(), initial.through)
            assert middle.start == initial.through.seq
            assert middle.removes == ("b",)
            await owner.commit([edit("a", 3, "closed", "sales"), edit("b", 3, "back")])
            await owner.commit([edit("c", 1, "other", "sales")])
            delta = await owner.collect(grants(), initial.through)
            assert delta.start == initial.through.seq
            assert delta.through.seq == owner.head
            assert delta.removes == ("a",)
            assert [(row.key, row.value.status) for row in delta.upserts] == [("b", "back")]
            self.replica.apply(delta)
            assert self.replica.get("a") is None
            assert self.replica.get("b") == delta.upserts[0]
            assert self.replica.get("c") is None
            assert (await owner.collect(grants(), delta.through)).start == owner.head

    async def test_concurrent_checkpoint_reads_share_successful_save(self) -> None:
        async with writer(Ticket, self.db, self.name) as owner, asyncio.timeout(10):
            assert isinstance(owner, _SqlProjection)
            await owner.commit([edit("a", 1, "open")])
            initial = await owner.checkpoint(grants())
            assert initial
            await owner.commit([edit("b", 1, "other", "sales")])
            with patch.object(owner, "_save_view", wraps=owner._save_view) as save:
                points = await asyncio.gather(*(owner.checkpoint(grants()) for _ in range(5)))
                assert all(
                    p and p.root == initial.root and p.cursor.seq == owner.head for p in points
                )
                assert save.await_count == 1

    async def test_warm_read_cannot_save_old_index_at_new_head(self) -> None:
        from projection_kit.recovery.checkpoint import restore

        async with writer(Ticket, self.db, self.name) as owner:
            await owner.commit([edit("a", 1, "open")])
            first = await owner.checkpoint(grants())
            assert first

            async def advance() -> None:
                await owner.commit([edit("a", 2, "closed")])

            with patch.object(owner, "_validate_read", side_effect=advance):
                with self.assertRaises(ReplayError):
                    await owner.checkpoint(grants())
            current = await owner.checkpoint(grants())
            restored = await restore(owner, grants(), typed=True)
            assert current and restored
            assert first.root != current.root == restored.root

    async def test_warm_index_survives_sql_commit_without_a_new_snapshot(self) -> None:
        from projection_kit.recovery.bootstrap import prime

        scope = grants()
        async with writer(
            Ticket, self.db, self.name, capacity=1, retention=1, chunk_size=1
        ) as owner:
            await owner.commit([edit("1", 1, "open"), edit("2", 1, "open")])
            for typed in (False, True):
                async with aclosing(prime(owner, scope, owner.catchup(scope), typed)) as stream:
                    frames = [frame async for frame in stream]
                assert len(frames) == 2
            base = owner.head
            before = {}
            for typed in (False, True):
                index = owner._repairs.get(scope, typed)
                assert index
                before[typed] = index.root
            assert before[True] != before[False]
            await owner.commit([edit("1", 2, "done"), edit("2", 2, "private", "other")])
            assert owner._expired(base)
            row = edit("1", 2, "done").row
            assert row
            for typed in (False, True):
                index = owner._repairs.get(scope, typed)
                assert index
                assert index.root == tree_from_rows([row], typed).root != before[typed]

    async def test_pinned_reader_does_not_block_writes(self) -> None:
        db = self.db.execution_options(isolation_level="READ COMMITTED")
        async with writer(Ticket, db, self.name, retention=1, capacity=1) as owner:
            assert isinstance(owner, _SqlProjection)
            await owner.commit([edit("a", 1, "open")])
            statement = select(history.c.seq).where(history.c.space == owner._space)
            async with owner._reader_transaction() as reader:
                async with asyncio.timeout(2):
                    await owner.commit([edit("a", 2, "done")])
                # The writer pruned seq 1 while the reader held its original snapshot.
                assert (await reader.scalars(statement)).all() == [1]
            async with owner._reader_transaction() as fresh:
                assert (await fresh.scalars(statement)).all() == [2]

    async def test_cancelled_spool_io_keeps_file_until_worker_exits(self) -> None:
        from threading import Event
        from unittest.mock import Mock

        async with asyncio.timeout(15), writer(Ticket, self.db, self.name) as owner:
            assert isinstance(owner, _SqlProjection)
            await owner.commit([edit("a", 1, "open")])
            loop = asyncio.get_running_loop()

            async def check(operation: str) -> None:
                with self.subTest(operation=operation), tempfile.TemporaryFile("w+b") as file:
                    entered, release, completed = asyncio.Event(), Event(), Event()
                    spool = Mock(wraps=file)

                    def blocked(*args: object) -> object:
                        loop.call_soon_threadsafe(entered.set)
                        assert release.wait(5)
                        result = getattr(file, operation)(*args)
                        completed.set()
                        return result

                    getattr(spool, operation).side_effect = blocked
                    with patch("projection_kit.storage.sql.TemporaryFile", return_value=spool):
                        reading = asyncio.create_task(owner.collect(grants()))
                        try:
                            await entered.wait()
                            for _ in range(2):
                                reading.cancel()
                                await asyncio.sleep(0)
                                assert not reading.done() and not file.closed
                        finally:
                            release.set()
                            with self.assertRaises(asyncio.CancelledError):
                                await reading
                        assert completed.is_set() and file.closed and not owner._snapshots

            for operation in ("readline", "write", "flush"):
                await check(operation)
            assert (await owner.collect(grants())).through.seq == 1

    async def test_cancelled_journal_replay_preserves_writer(self) -> None:
        """Cancel inside driver I/O after the ring has overflowed."""
        from typing import Any

        from sqlalchemy import event

        async with writer(Ticket, self.db, self.name, capacity=1) as owner:
            async with aclosing(owner.catchup(grants())) as frames:
                start = (await anext(frames)).through
            await owner.commit([edit("a", 1, "open"), edit("b", 1, "open")])
            entered = asyncio.Event()

            def delay_log_read(
                conn: Any, cursor: Any, sql: str, params: Any, context: Any, many: bool
            ) -> tuple[str, Any]:
                if "FROM pk_log" in sql:
                    entered.set()
                    delay = "pg_sleep(1)" if self.db.dialect.name == "postgresql" else "SLEEP(1)"
                    sql = sql.replace("SELECT ", f"SELECT {delay}, ", 1)
                return sql, params

            async def replay() -> list[int]:
                return [f.through.seq async for f in owner.catchup(grants(), start)]

            event.listen(self.db.sync_engine, "before_cursor_execute", delay_log_read, retval=True)
            try:
                async with asyncio.timeout(5), asyncio.TaskGroup() as group:
                    reader = group.create_task(replay())
                    await entered.wait()
                    reader.cancel()
                assert reader.cancelled()
            finally:
                event.remove(self.db.sync_engine, "before_cursor_execute", delay_log_read)
            assert await owner.commit([edit("a", 2, "done")]) == 1
            assert await replay() == [3]

    async def test_cancelled_repair_preserves_writer(self) -> None:
        async with writer(Ticket, self.db, self.name) as owner:
            assert isinstance(owner, _SqlProjection)
            with self.assertRaises(asyncio.CancelledError):
                async with owner._reader_transaction() as reader:
                    await reader.execute(text("SELECT 1"))
                    raise asyncio.CancelledError
            assert await owner.commit([edit("1", 1, "open")]) == 1

    async def test_clean_exit_unlocks_before_socket_close(self) -> None:
        """A delayed server disconnect must not block an immediate replacement."""
        from sqlalchemy.ext.asyncio import AsyncConnection

        close = AsyncConnection.close
        marks: list[int] = []
        retiring: AsyncConnection | None = None

        async def check_release(conn: AsyncConnection) -> None:
            try:
                if conn is retiring:
                    async with writer(Ticket, self.db, self.name) as replacement:
                        marks.append(replacement.watermark)
            finally:
                await close(conn)

        with patch.object(AsyncConnection, "close", check_release):
            async with writer(Ticket, self.db, self.name) as owner:
                assert isinstance(owner, _SqlProjection)
                await owner.commit([], 7)
                retiring = owner._db
        assert marks == [7]

    async def test_rebuilt_checkpoint_replaces_impossible_sequence(self) -> None:
        from projection_kit.recovery.bootstrap import prime
        from projection_kit.recovery.checkpoint import restore

        scope = grants()
        async with writer(Ticket, self.db, self.name) as owner:
            assert isinstance(owner, _SqlProjection)
            await owner.commit([edit("1", 1, "open")])
            async for _ in prime(owner, scope, owner.catchup(scope)):
                pass
            async with self.db.begin() as db:
                await db.execute(
                    text(
                        "UPDATE pk_repair_views SET seq=999, manifest='broken' WHERE space=:space"
                    ),
                    {"space": owner._space},
                )
            assert await restore(owner, scope) is None
        async with writer(Ticket, self.db, self.name) as rebuilt:
            async for _ in prime(rebuilt, scope, rebuilt.catchup(scope)):
                pass
        async with writer(Ticket, self.db, self.name) as recovered:
            view = await restore(recovered, scope)
            assert view and view.manifest.seq == recovered.head

    async def test_restore_after_sql_writer_replacement(self) -> None:
        from projection_kit.recovery.bootstrap import prime
        from projection_kit.recovery.checkpoint import restore

        scope = grants()
        async with writer(
            Ticket, self.db, self.name, capacity=1, retention=1, snapshot_limit=1
        ) as owner:
            await owner.commit([edit(str(i), 1, "open") for i in range(500)])
            async with aclosing(prime(owner, scope, owner.catchup(scope))) as stream:
                async for _ in stream:
                    pass
            await owner.commit(
                [
                    edit("0", 2, "done"),
                    edit("1", 2, "moved", "hidden"),
                    Observation[Ticket](key="2", revision=2, row=None),
                ]
            )
            wanted = tree_from_rows(
                [r async for frame in owner.catchup(scope) for r in frame.upserts], False
            )
        async with writer(Ticket, self.db, self.name, capacity=1, retention=2) as recovered:
            with patch.object(
                recovered, "_snapshot_pages", side_effect=AssertionError("full scan")
            ):
                view = await restore(recovered, scope)
                assert view and view.root == wanted.root and view.branches == wanted.branches
                prefix = wanted.leaves["0"][0]
                branch = await view.select((prefix,))
                expected = edit("0", 2, "done").row
                assert branch and Row[Ticket].model_validate_json(branch.payload("0")) == expected
                assert set(k for b in branch.buckets.values() for k in b) == {
                    k for k, (p, _) in wanted.leaves.items() if p == prefix
                }
                await recovered.commit([edit("0", 3, "live")])
                frozen = await view.select((prefix,))
                assert frozen and frozen.root == branch.root
                assert Row[Ticket].model_validate_json(frozen.payload("0")) == expected
                await recovered.commit([edit("3", 2, "changed")])
                assert view.manifest.seq < recovered._ring.floor
                retained = await view.select((prefix,))
                assert retained and retained.root == branch.root
                assert Row[Ticket].model_validate_json(retained.payload("0")) == expected
                await recovered.commit([edit("0", 4, "newer")])
                assert await view.select((prefix,)) is None

    async def test_scoped_repair_after_history_expiry(self) -> None:
        from projection_kit.synchronization.receipts import channel_key, sign
        from tests.support.repair_reference import repair

        secret = os.urandom(32)
        key = channel_key(secret, self.name)
        scope = grants()
        async with writer(
            Ticket, self.db, self.name, chunk_size=1, capacity=1, retention=1
        ) as owner:
            await owner.commit([edit("old", 1, "open")])
            async with aclosing(owner.catchup(scope)) as frames:
                frame = await anext(frames)
                self.replica.apply(frame, resume=sign(key, frame.through))
            await owner.commit(
                [edit("old", 2, "hidden", "private"), edit("a", 1, "open"), edit("b", 1, "done")]
            )
            auth = AsyncMock(return_value=scope)
            assert await repair(owner, self.replica, auth, self.name, secret, limit=3) == 3
            assert self.replica.get("old") is None
            assert self.replica.get("a") == edit("a", 1, "open").row
            assert self.replica.get("b") == edit("b", 1, "done").row
            assert self.replica.cursor and self.replica.cursor.seq == owner.head

    async def test_snapshot_reconciliation_across_owners(self) -> None:
        source = AsyncMock()
        a, b = edit("a", 1, "open").row, edit("b", 1, "open").row
        assert a and b
        source.fetch_snapshot.return_value = Snapshot[Ticket](revision=1, total=2, rows=(a, b))
        async with writer(Ticket, self.db, self.name) as owner:
            self.assertEqual(await SnapshotPoller(owner, source).scan(), 2)
        async with writer(Ticket, self.db, self.name) as owner:
            source.fetch_snapshot.return_value = Snapshot[Ticket](revision=2, total=1, rows=(a,))
            self.assertEqual(await SnapshotPoller(owner, source).scan(), 1)
            self.assertEqual((owner.watermark, owner.head), (2, 3))

    async def test_snapshot_build_is_shared_without_serializing_readers(self) -> None:
        """A paused transfer must not hold the database slot or gate new publications."""
        async with writer(Ticket, self.db, self.name, snapshot_limit=1, chunk_size=1) as owner:
            assert isinstance(owner, _SqlProjection)
            await owner.commit(
                [edit("a", 1, "old"), edit("b", 1, "old"), edit("x", 1, "hidden", "other")]
            )
            other = grants().model_copy(update={"reader": "B"})
            async with asyncio.timeout(5), aclosing(owner.catchup(grants())) as slow:
                first = await anext(slow)
                peer = [part async for part in owner.catchup(other)]
                assert peer[0].chunk == first.chunk
                assert peer[0].through.binding != first.through.binding
                assert peer[0].upserts[0] is not first.upserts[0]
                assert {r.key for part in peer for r in part.upserts} == {"a", "b"}
                for update in (
                    {"tenant_id": "elsewhere"},
                    {"policy_version": "2"},
                    {"topics": frozenset({"other"})},
                ):
                    scoped = other.model_copy(update=update)
                    frames = [part async for part in owner.catchup(scoped)]
                    assert frames[0].chunk != first.chunk
                    expected = {"x"} if "topics" in update else {"a", "b"}
                    assert {r.key for part in frames for r in part.upserts} == expected
                await owner.commit([edit("a", 2, "new")])
                latest = [part async for part in owner.catchup(other)]
                assert latest[0].through.seq == 4
                assert latest[0].chunk != first.chunk
                assert (await anext(slow)).through == first.through
            assert not owner._snapshots

    async def test_snapshot_encoding_keeps_private_receipts(self) -> None:
        signing = os.urandom(32)
        revoked: set[str] = set()

        async def authorize(principal: str, query: Filter) -> Scope | None:
            if principal in revoked:
                return None
            if principal == "changed":
                revoked.add(principal)
            return grants().model_copy(update={"reader": principal})

        async with writer(Ticket, self.db, self.name) as owner:
            await owner.commit([edit("a", 1, "open")])
            app = create_app(
                owner,
                Filter,
                authorize,
                identify=identify,
                signing_key=signing,
                share_payloads=True,
            )
            async with (
                aclosing(owner.catchup(grants())) as slow,
                httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app), base_url="http://test"
                ) as http,
            ):
                await anext(slow)

                async def read(reader: str) -> httpx.Response:
                    return await http.post(
                        "/v1/sync",
                        headers={"Authorization": f"Bearer {reader}"},
                        json={"request_id": reader, "data": {"team": "payments"}, "live": False},
                    )

                row = owner.contracts.row
                with (
                    patch.object(EventEncoder, "_body", wraps=EventEncoder._body) as encode,
                    patch.object(
                        row, "model_validate_json", wraps=row.model_validate_json
                    ) as decode,
                ):
                    for reader in ("A", "B"):
                        response = await read(reader)
                        message = ResponseEnvelope[Ticket].model_validate_json(
                            response.text.splitlines()[1][6:]
                        )
                        assert message.request_id == reader and message.resume
                        scope = grants().model_copy(update={"reader": reader})
                        assert valid(signing, message.resume, owner.binding(scope))
                        assert message.data.upserts[0].key == "a"
                    assert encode.call_count == decode.call_count == 1
                    denied = await read("changed")
                    assert "access_changed" in denied.text and "upserts" not in denied.text
                    assert decode.call_count == 1
                    revoked.add("A")
                    assert (await read("A")).status_code == 401
                    await owner.commit([edit("a", 2, "closed")])
                    async with aclosing(owner.catchup(grants())) as newer:
                        await anext(newer)
                        decode.reset_mock()  # Count only the two uncached HTTP readers.
                        with patch("projection_kit.transport.sse._MAX_BODY_BYTES", 1):
                            await read("B")
                            await read("B")
                        assert encode.call_count == 3 and decode.call_count == 2

    async def test_page_cache_follows_spool_lifetime(self) -> None:
        """Evict the last reader's pages even if another scope is still active."""
        encoder = EventEncoder[Ticket](ResponseEnvelope[Ticket], "", True)
        other = grants().model_copy(update={"topics": frozenset({"other"})})
        async with writer(Ticket, self.db, self.name, chunk_size=1) as owner:
            assert isinstance(owner, _SqlProjection)
            await owner.commit([edit("a", 1, "open"), edit("b", 1, "done")])
            async with aclosing(owner._snapshot_pages(grants())) as pages:
                first = await anext(pages)
                body, count = encoder._page(first)
                assert count == 1
                cost = encoder._bytes
                assert cost > 0
                async with aclosing(owner._snapshot_pages(other)) as empty:
                    hidden = await anext(empty)
                    assert encoder._page(hidden)[1] == 0
                    assert encoder._bytes > cost
                assert encoder._bytes == cost and list(encoder._pages) == [first.chunk]
                with patch("projection_kit.transport.sse._MAX_CHUNKS", 1):
                    second = await anext(pages)
                    assert encoder._page(second)[0] != body
                    assert list(encoder._pages) == [second.chunk]
                    # A second reader repopulates the evicted page. Its grant
                    # must be collectible while the first reader keeps the spool open.
                    import gc
                    import weakref

                    reader = grants()
                    topics = weakref.ref(reader.topics)
                    async with aclosing(owner._snapshot_pages(reader)) as late:
                        assert encoder._page(await anext(late)) == (body, count)
                    del reader
                    gc.collect()
                    assert topics() is None
                    assert encoder._bytes == cost
            assert not encoder._pages and encoder._bytes == 0

    async def test_shared_cold_start_and_typed_priming(self) -> None:
        """A repair seed and the first send share validation. Direct callers stay independent."""
        from projection_kit.recovery.bootstrap import prime

        encoder = EventEncoder[Ticket](ResponseEnvelope[Ticket], "", True)
        async with writer(Ticket, self.db, self.name, chunk_size=1) as owner:
            assert isinstance(owner, _SqlProjection)
            await owner.commit([edit("x", 1, "open"), edit("y", 1, "open")])
            async with aclosing(owner.catchup(grants())) as anchor:
                await anext(anchor)
                row = owner.contracts.row
                with patch.object(
                    row, "model_validate_json", wraps=row.model_validate_json
                ) as decode:
                    for _ in range(2):
                        async for page in prime(
                            owner, grants(), owner._snapshot_pages(grants()), True
                        ):
                            assert not isinstance(page, Frame)
                            assert encoder._page(page)[1] == 1
                    assert decode.call_count == 2
                    assert owner._repairs.get(grants(), True) is not None
                    assert len([f async for f in owner.catchup(grants())]) == 2
                    assert decode.call_count == 4
            assert not encoder._pages

    async def test_shared_page_released_at_live_handoff(self) -> None:
        """An edit during bootstrap reaches the reader and releases the old page."""
        from weakref import ref

        from projection_kit.configuration.timing import StreamSettings
        from projection_kit.publication.live import SnapshotPage
        from projection_kit.recovery.delivery import DeliveryPlan

        encoder = EventEncoder[Ticket](ResponseEnvelope[Ticket], "", True)
        async with asyncio.timeout(5), writer(Ticket, self.db, self.name) as owner:
            assert isinstance(owner, _SqlProjection)
            await owner.commit([edit("x", 1, "open")])
            plan = DeliveryPlan(
                owner, "", grants(), "request", b"key", True, StreamSettings(), None, None
            )
            async with aclosing(plan.messages(share_payloads=True)) as stream:
                page = await anext(stream)
                assert isinstance(page, SnapshotPage)
                assert encoder._page(page)[1] == 1
                previous = ref(page)
                await owner.commit([edit("x", 2, "closed")])
                assert plan.acknowledge(page)
                del page
                delta = await anext(stream)
                assert isinstance(delta, Frame)
                assert delta.start == 1 and delta.through.seq == 2
                assert previous() is None
                assert not owner._snapshots and not encoder._pages

    async def test_snapshot_limit_fails_before_delivery(self) -> None:
        async with writer(Ticket, self.db, self.name, snapshot_bytes=1) as owner:
            assert isinstance(owner, _SqlProjection)
            await owner.commit([edit("a", 1, "open")])
            with self.assertRaisesRegex(StorageError, "snapshot_bytes"):
                await anext(owner.catchup(grants()))
            assert not owner._snapshots
            await owner.commit([edit("a", 2, "closed")])

    async def test_snapshot_cancellation_is_per_reader(self) -> None:
        async with (
            writer(Ticket, self.db, self.name, snapshot_limit=1) as owner,
            asyncio.timeout(5),
        ):
            assert isinstance(owner, _SqlProjection)
            await owner.commit([edit("a", 1, "open")])
            build = owner._materialize
            entered, release = asyncio.Event(), asyncio.Event()

            async def blocked(scope: Scope, spool: BinaryIO) -> tuple[int, int]:
                entered.set()
                await release.wait()
                return await build(scope, spool)

            with patch.object(owner, "_materialize", blocked):
                first = asyncio.create_task(anext(owner.catchup(grants())))
                await entered.wait()
                async with owner._acquire_snapshot(grants()) as shared:
                    assert shared.readers == 2
                    first.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await first
                    release.set()
                    async with aclosing(owner.catchup(grants())) as peer:
                        frame = await anext(peer)
                        assert frame.upserts[0].key == "a"
                        assert frame.chunk and frame.chunk.snapshot == shared.id
                assert shared.file.closed
                entered.clear()
                release.clear()
                last = asyncio.create_task(anext(owner.catchup(grants())))
                await entered.wait()
                current = next(iter(owner._snapshots.values()))
                last.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await last
                assert current.file.closed and current.build.cancelled()
                assert not owner._snapshots and owner._slots == 2
            assert len([part async for part in owner.catchup(grants())]) == 1

    async def test_collect_pins_snapshot_after_waiting_for_build(self) -> None:
        async with (
            writer(Ticket, self.db, self.name, snapshot_limit=1, chunk_size=1) as owner,
            asyncio.timeout(5),
        ):
            assert isinstance(owner, _SqlProjection)
            await owner.commit([edit("a", 1, "old")])
            async with owner._builds:
                pending = asyncio.create_task(owner.collect(grants()))
                await asyncio.sleep(0)
                assert owner._snapshots
                await owner.commit([edit("a", 2, "new"), edit("b", 1, "new")])
            snapshot = await pending
            assert snapshot.through.seq == owner.head
            assert {row.key for row in snapshot.upserts} == {"a", "b"}

    async def test_full_spool_queue_wakes_on_retirement(self) -> None:
        async with (
            writer(Ticket, self.db, self.name, snapshot_limit=1) as owner,
            asyncio.timeout(5),
        ):
            assert isinstance(owner, _SqlProjection)
            await owner.commit([edit("x", 1, "open")])
            third = grants().model_copy(update={"policy_version": "third"})
            async with full_snapshot_queue(owner) as queued:
                pending = asyncio.create_task(anext(owner.catchup(third)))
                await queued.wait()
                assert len(owner._snapshots) == 2
                owner._retire()
                with self.assertRaises(WriterUnavailable):
                    await pending
            assert not owner._snapshots

    async def test_snapshot_isolation_and_live_handoff(self) -> None:
        async with writer(Ticket, self.db, self.name, chunk_size=1) as owner:
            await owner.commit(
                [edit("a", 1, "old"), edit("b", 1, "old"), edit("x", 1, "deny", "other")]
            )
            async with aclosing(owner.watch(grants())) as stream:
                first = await anext(stream)
                self.replica.apply(first)
                self.assertIsNone(self.replica.cursor)
                self.assertIsNone(self.replica.get("a"))
                await owner.commit([edit("b", 2, "new")])
                final = await anext(stream)
                self.assertEqual(first.through, final.through)
                self.assertEqual(final.upserts[0].value.status, "old")
                self.replica.apply(final)
                self.assertEqual(self.replica.cursor, first.through)
                self.assertIsNone(self.replica.get("x"))
                delta = await asyncio.wait_for(anext(stream), 2)
                self.assertEqual((delta.start, delta.through.seq), (3, 4))
                self.replica.apply(delta)
                self.assertEqual(self.replica.get("b"), edit("b", 2, "new").row)
                with self.assertRaises(ReplayError):
                    self.replica.apply(final)

    async def terminate(self, session: int) -> None:
        async with self.db.begin() as killer:
            if self.env == "PG_TEST_URL":
                self.assertTrue(
                    await killer.scalar(
                        text("SELECT pg_terminate_backend(:session,5000)"), {"session": session}
                    )
                )
            else:
                await killer.execute(text("KILL CONNECTION :session"), {"session": session})

    async def test_takeover_retires_cached_reads_and_wakes_watchers(self) -> None:
        for operation in ("checkpoint", "replay", "heartbeat", "snapshot"):
            with self.subTest(operation=operation):
                name = uuid4().hex
                async with (
                    asyncio.timeout(10),
                    writer(Ticket, self.db, name) as old,
                    aclosing(old.watch(grants(), heartbeat=0.01)) as live,
                    aclosing(old.watch(grants(), heartbeat=60)) as waiting,
                ):
                    assert isinstance(old, _SqlProjection)
                    await old.commit([edit("a", 1, "old")])
                    first = await old.checkpoint(grants())
                    assert first
                    await anext(live)
                    await anext(waiting)
                    blocked = asyncio.ensure_future(anext(waiting))
                    await asyncio.sleep(0)
                    assert not blocked.done()
                    await self.terminate(old._session_id)
                    async with writer(Ticket, self.db, name, wait=True) as current:
                        await current.commit([edit("a", 2, "new")])
                        with self.assertRaises(WriterUnavailable):
                            match operation:
                                case "checkpoint":
                                    await old.checkpoint(grants())
                                case "replay":
                                    await old.collect(grants(), first.cursor)
                                case "heartbeat":
                                    await anext(live)
                                case "snapshot":
                                    await old.collect(grants())
                        with self.assertRaises(WriterUnavailable):
                            old.ensure_active()
                        with self.assertRaises(WriterUnavailable):
                            await asyncio.wait_for(blocked, 2)
                        with self.assertRaises(WriterUnavailable):
                            await old.commit([edit("a", 3, "stale")])
                        assert (await current.collect(grants())).through.seq == 2

    async def test_takeover_resumes_after_buffered_commit(self) -> None:
        async with (
            asyncio.timeout(10),
            writer(Ticket, self.db, self.name) as old,
            aclosing(old.watch(grants(), heartbeat=0.02)) as live,
        ):
            assert isinstance(old, _SqlProjection)
            await old.commit([edit("a", 1, "first")])
            self.replica.apply(await anext(live))
            await old.commit([edit("a", 2, "pending")])
            await self.terminate(old._session_id)
            async with writer(Ticket, self.db, self.name, wait=True) as current:
                latest = edit("a", 3, "replacement")
                await current.commit([latest])
                buffered = await anext(live)
                assert buffered.start == 1 and buffered.through.seq == 2
                self.replica.apply(buffered)
                with self.assertRaises(WriterUnavailable):
                    await anext(live)
                delta = await current.collect(grants(), buffered.through)
                assert delta.start == 2 and delta.through.seq == 3
                self.replica.apply(delta)
                assert self.replica.get("a") == latest.row

    async def test_interrupted_transaction(self) -> None:
        await self.check_interruption(committed=False)

    async def test_lost_commit_acknowledgement(self) -> None:
        await self.check_interruption(committed=True)

    async def check_interruption(self, *, committed: bool) -> None:
        old, new = edit("a", 1, "old"), edit("a", 2, "new")
        async with asyncio.timeout(10), writer(Ticket, self.db, self.name) as owner:
            assert isinstance(owner, _SqlProjection)
            await owner.commit([old], 10)
            initial = [f async for f in owner.catchup(grants())]
            self.replica.apply(initial[0])
            cursor = initial[0].through
            space = owner._space
            if committed:
                # The server commits for real. Simulate losing its response inside the driver.
                dialect = self.db.sync_engine.dialect
                commit = dialect.do_commit

                def lose_ack(connection: PoolProxiedConnection) -> None:
                    commit(connection)
                    raise SQLAlchemyError("commit result unavailable")

                fault = patch.object(dialect, "do_commit", side_effect=lose_ack)
            else:
                persist = owner._persist

                async def interrupt(
                    batch: Batch[Ticket], head: int, mark: int | None, clocks: str | None
                ) -> int:
                    pruned = await persist(batch, head, mark, clocks)
                    await self.terminate(owner._session_id)
                    return pruned

                fault = patch.object(owner, "_persist", side_effect=interrupt)
            with fault as injected, self.assertRaises(WriterUnavailable):
                await owner.commit([new], 20)
            injected.assert_called_once()
            self.assertEqual((owner.head, owner.watermark), (1, 10))
            with self.assertRaises(WriterUnavailable):
                owner.ensure_active()

        expected = 2 if committed else 1
        # MySQL can still be releasing the old session's lock after termination.
        async with asyncio.timeout(10), writer(Ticket, self.db, self.name, wait=True) as recovered:
            self.assertEqual((recovered.head, recovered.watermark), (expected, 10 * expected))
            async with self.db.connect() as conn:
                log = await conn.scalars(
                    select(history.c.seq).where(history.c.space == space).order_by(history.c.seq)
                )
                self.assertEqual(log.all(), list(range(1, expected + 1)))
                row = (new if committed else old).row
                assert row
                self.assertEqual(
                    await conn.scalar(select(rows.c.leaf_v1).where(rows.c.space == space)),
                    bytes.fromhex(fingerprint(row)),
                )
                self.assertEqual(
                    await conn.scalar(select(rows.c.revision).where(rows.c.space == space)),
                    expected,
                )
            snapshot = [f async for f in recovered.catchup(grants())]
            self.assertEqual(snapshot[0].upserts, ((new if committed else old).row,))
            self.assertEqual(await recovered.commit([new], 20), int(not committed))
            self.assertEqual(await recovered.commit([new], 20), 0)
            self.assertEqual((recovered.head, recovered.watermark), (2, 20))
            frames = [f async for f in recovered.catchup(grants(), cursor)]
            self.assertEqual(len(frames), 1)
            self.assertEqual((frames[0].start, frames[0].through.seq), (1, 2))
            self.replica.apply(frames[0])
            self.assertEqual(self.replica.get("a"), new.row)

    async def test_failover_and_cold_log(self) -> None:
        async with writer(Ticket, self.db, self.name) as owner:
            assert isinstance(owner, _SqlProjection)
            initial = [f async for f in owner.catchup(grants())]
            start = initial[0].through
            await owner.commit([edit("a", 1, "live")], 91)
            with self.assertRaises(WriterUnavailable):
                async with writer(Ticket, self.db, self.name):
                    self.fail("two owners")

            async def standby() -> None:
                async with writer(Ticket, self.db, self.name, wait=True) as recovered:
                    self.assertEqual(recovered.watermark, 91)
                    replay = [f async for f in recovered.catchup(grants(), start)]
                    self.assertEqual(replay[0].start, 0)
                    self.assertEqual(replay[0].upserts[0].key, "a")
                    self.assertEqual(await recovered.commit([edit("a", 1, "live")]), 0)
                    self.assertEqual(await recovered.commit([edit("b", 1, "new")]), 1)
                    self.assertEqual(recovered.head, 2)

            waiting = asyncio.create_task(standby())
            await asyncio.sleep(0.05)
            self.assertFalse(waiting.done())
            await self.terminate(owner._session_id)
            with self.assertRaises(WriterUnavailable):
                await owner.commit([edit("stale", 1, "no")])
            await asyncio.wait_for(waiting, 4)

    async def test_watermark_only_commit_preserves_repair_clocks(self) -> None:
        async with writer(Ticket, self.db, self.name) as owner:
            await owner.commit([edit("a", 1, "new")], 5)
            with patch("projection_kit.storage.sql.tick") as tick:
                await owner.commit([], 6)
                tick.assert_not_called()
        async with writer(Ticket, self.db, self.name) as reopened:
            self.assertEqual((reopened.head, reopened.watermark), (1, 6))

    async def test_invalid_history_falls_back_to_scoped_snapshot(self) -> None:
        async with writer(Ticket, self.db, self.name, capacity=1) as owner:
            assert isinstance(owner, _SqlProjection)
            async with aclosing(owner.catchup(grants())) as initial:
                base = (await anext(initial)).through
            await owner.commit([edit("a", 1, "ok"), edit("x", 1, "hidden", "other")])
            target = history.c.space == owner._space
            async with self.db.begin() as conn:
                original = (
                    await conn.execute(select(history.c.payload).where(target, history.c.seq == 2))
                ).scalar_one()
            for payload in (original.replace("other", "payments"), "{"):
                async with self.db.begin() as conn:
                    await conn.execute(
                        history.update().where(target, history.c.seq == 2).values(payload=payload)
                    )
                frames = [frame async for frame in owner.catchup(grants(), base)]
                self.assertEqual(len(frames), 1)
                self.assertIsNone(frames[0].start)
                self.assertEqual(frames[0].upserts, (edit("a", 1, "ok").row,))
            self.replica.apply(frames[0])
            self.assertEqual(self.replica.get("a"), edit("a", 1, "ok").row)
            self.assertIsNone(self.replica.get("x"))
            self.assertEqual(frames[0].through.seq, owner.head)

    async def test_rollback_and_expiry(self) -> None:
        async with writer(Ticket, self.db, self.name, retention=2, capacity=1) as owner:
            initial = [f async for f in owner.catchup(grants())]
            old = initial[0].through
            await owner.commit([edit("a", 1, "new")], 5)
            with self.assertRaises(RevisionConflict):
                await owner.commit([edit("b", 1, "oops"), edit("a", 1, "contradiction")], 6)
            self.assertEqual((owner.watermark, owner.head), (5, 1))
            await owner.commit([edit("a", 2, "moved", "elsewhere"), edit("c", 1, "yes")], 7)
            frames = [f async for f in owner.catchup(grants(), old)]
            self.assertIsNone(frames[0].start)
            self.assertEqual([r.key for r in frames[0].upserts], ["c"])


class MysqlTests(SqlTests):
    env = "MYSQL_TEST_URL"
