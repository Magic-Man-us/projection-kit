"""Exercise the same public subscription and client recovery on every configured backend."""

import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from typing import cast
from uuid import uuid4

import httpx
import pytest
from pydantic import BaseModel, SecretStr
from sqlalchemy.exc import SQLAlchemyError

from examples.tickets import Ticket, edit
from projection_kit import Scope, Server, Settings, SQLite, open_projection
from projection_kit.contracts.errors import (
    ReplayError,
    RevisionConflict,
    StorageError,
    WriterUnavailable,
)
from projection_kit.contracts.wire import ResponseEnvelope
from projection_kit.replica.sqlite import Replica
from projection_kit.transport.api import create_app
from tests.support.host import identify


class Selection(BaseModel):
    team: str


@pytest.mark.integration
class BackendTests(unittest.IsolatedAsyncioTestCase):
    async def test_lock_failure_preserves_cause(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            config = Settings(backend=SQLite(path=str(Path(directory) / "missing" / "db")))
            with self.assertRaises(StorageError) as raised:
                async with open_projection(Ticket, config):
                    self.fail("unexpected lock acquisition")
            self.assertIsInstance(raised.exception.__cause__, sqlite3.OperationalError)

    async def round_trip(self, backend: SQLite | Server) -> None:
        permitted = True

        async def authorize(secret: str, query: Selection) -> Scope | None:
            if permitted and query.team == "allowed" and secret == "ok":
                return Scope(reader="reader", topics=frozenset({"allowed"}), policy_version="v1")
            return None

        settings = Settings(backend=backend, chunk_size=1)
        if isinstance(backend, Server):
            original = SQLAlchemyError("host operation failed")
            with self.assertRaises(SQLAlchemyError) as raised:
                async with open_projection(Ticket, settings, initialize=True):
                    raise original
            self.assertIs(raised.exception, original)
        async with open_projection(Ticket, settings, initialize=True) as engine:
            with self.assertRaises(WriterUnavailable):
                async with open_projection(Ticket, settings):
                    self.fail("duplicate writer")
            await engine.commit(
                [
                    edit("A", 1, "first", "allowed"),
                    edit("a", 1, "second", "allowed"),
                    edit("hidden", 1, "private", "other"),
                ]
            )
            app = create_app(
                engine, Selection, authorize, identify=identify, signing_key=os.urandom(32)
            )
            local = Replica(Ticket)
            self.addCleanup(local.close)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://test",
                headers={"Authorization": "Bearer ok"},
            ) as client:
                body = {"data": {"team": "allowed"}, "request_id": "r", "live": False}
                result = await client.post("/v1/sync", json=body)
                frames = [
                    ResponseEnvelope[Ticket].model_validate_json(line[6:])
                    for line in result.text.splitlines()
                    if line.startswith("data: ")
                ]
                self.assertEqual(len(frames), 2)
                first, final = frames
                self.assertIsNone(first.resume)
                with self.assertRaises(ReplayError):
                    local.apply(final.data, resume=final.resume)
                local.apply(first.data)
                self.assertIsNone(local.cursor)
                local.apply(final.data, resume=final.resume)
                self.assertEqual(local.resume, final.resume)
                self.assertIsNone(local.get("hidden"))
                assert local.resume
                await engine.commit([edit("A", 2, "moved", "other")])
                result = await client.post(
                    "/v1/sync", json={**body, "resume": local.resume.model_dump()}
                )
                delta = ResponseEnvelope[Ticket].model_validate_json(
                    result.text.splitlines()[1][6:]
                )
                self.assertEqual(delta.data.removes, ("A",))
                local.apply(delta.data, resume=delta.resume)
                self.assertIsNone(local.get("A"))
                self.assertIsNotNone(local.get("a"))
                permitted = False
                denied = await client.post("/v1/sync", json=body)
                self.assertEqual(denied.status_code, 401)

            previous = engine.head, engine.watermark
            for invalid in (True, 1.5, float("inf"), float("nan"), -1, 2**63):
                with self.subTest(mark=invalid), self.assertRaisesRegex(ValueError, "watermark"):
                    await engine.commit([edit("invalid", 1, "bad")], mark=cast(int, invalid))
                self.assertEqual((engine.head, engine.watermark), previous)

            # Exercise a second lookup group and a conflict hidden behind a newer edit.
            batch = [edit(str(i), 1, "unchanged") for i in range(501)]
            self.assertEqual(await engine.commit(iter(batch)), 501)
            self.assertEqual(await engine.commit(iter(batch)), 0)
            head = engine.head
            with self.assertRaises(RevisionConflict):
                await engine.commit([edit("500", 2, "new"), edit("500", 1, "different")], mark=99)
            self.assertEqual((engine.head, engine.watermark), (head, 0))

    async def test_file_sqlite(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            await self.round_trip(SQLite(path=str(Path(root) / "state.db")))

    @unittest.skipUnless(os.getenv("PG_TEST_URL"), "requires disposable PostgreSQL")
    @pytest.mark.database
    async def test_postgresql(self) -> None:
        await self.round_trip(
            Server(
                kind="postgresql", url=SecretStr(os.environ["PG_TEST_URL"]), partition=uuid4().hex
            )
        )

    @unittest.skipUnless(os.getenv("MYSQL_TEST_URL"), "requires disposable MySQL")
    @pytest.mark.database
    async def test_mysql(self) -> None:
        await self.round_trip(
            Server(kind="mysql", url=SecretStr(os.environ["MYSQL_TEST_URL"]), partition=uuid4().hex)
        )


@pytest.mark.integration
def test_managed_source_bootstraps_and_stops_before_reopening(tmp_path: Path) -> None:
    import asyncio

    from examples.tickets import Fixture
    from projection_kit import Page
    from projection_kit.configuration.writer import PollSettings

    async def check() -> None:
        started = asyncio.Event()
        stopped = asyncio.Event()

        class Source(Fixture):
            async def fetch(self, since: int, until: int, token: str | None) -> Page[Ticket]:
                if since == 0:
                    return await super().fetch(since, until, token)
                started.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    stopped.set()
                raise AssertionError("expected cancellation")

        config = Settings(
            backend=SQLite(path=str(tmp_path / "store.db")),
            polling=PollSettings(interval=0.01, overlap_ms=0),
        )
        async with asyncio.timeout(5):
            async with open_projection(Ticket, config, source=Source()) as projection:
                assert projection.watermark > 0
                await started.wait()
            assert stopped.is_set()
            async with open_projection(Ticket, config) as reopened:
                assert reopened.watermark > 0

    asyncio.run(check())


@pytest.mark.integration
def test_polling_preserves_consumer_exception() -> None:
    import asyncio

    from examples.tickets import Fixture

    async def check() -> None:
        error = LookupError("host failure")
        for source in (None, Fixture()):
            with pytest.raises(LookupError) as caught:
                async with open_projection(Ticket, source=source):
                    raise error
            assert caught.value is error

    asyncio.run(check())


@pytest.mark.integration
def test_readme_projection() -> None:
    import subprocess
    import sys

    root = Path(__file__).resolve().parents[2]
    example = (root / "README.md").read_text().split("```python\n", 1)[1].split("```", 1)[0]
    result = subprocess.run(
        [sys.executable, "-c", example], check=True, capture_output=True, text=True, timeout=10
    )
    assert result.stdout.strip() == "42 passed"


@pytest.mark.integration
def test_initial_failure_releases_storage(tmp_path: Path) -> None:
    import asyncio

    from projection_kit import Page
    from projection_kit.contracts.errors import TransientSourceError

    class Unavailable:
        async def fetch(self, since: int, until: int, token: str | None) -> Page[Ticket]:
            raise TransientSourceError("initial scan")

    async def check() -> None:
        config = Settings(backend=SQLite(path=str(tmp_path / "store.db")))
        with pytest.raises(TransientSourceError, match="initial scan"):
            async with open_projection(Ticket, config, source=Unavailable()):
                pytest.fail("service started before the first successful scan")
        async with open_projection(Ticket, config) as reopened:
            assert reopened.watermark == 0

    asyncio.run(check())


@pytest.mark.integration
@pytest.mark.parametrize(
    "variable",
    [
        None,
        pytest.param("PG_TEST_URL", marks=pytest.mark.database),
        pytest.param("MYSQL_TEST_URL", marks=pytest.mark.database),
    ],
)
def test_context_exit_retires_cached_reads_and_waiters(variable: str | None) -> None:
    import asyncio
    from contextlib import aclosing

    async def check() -> None:
        settings = None
        if variable:
            url = os.getenv(variable)
            if not url:
                pytest.skip("requires disposable server")
            settings = Settings(
                backend=Server(
                    kind="mysql" if variable == "MYSQL_TEST_URL" else "postgresql",
                    url=SecretStr(url),
                    partition=uuid4().hex,
                )
            )
        scope = Scope(reader="r", policy_version="1", topics=frozenset({"payments"}))
        empty = scope.model_copy(update={"topics": frozenset()})
        async with open_projection(Ticket, settings, initialize=True) as owner:
            async with aclosing(owner.catchup(scope)) as frames:
                initial = (await anext(frames)).through
            await owner.commit([edit("a", 1, "new")])
            watcher = owner.watch(empty, heartbeat=60)
            await anext(watcher)
            ready = asyncio.Event()

            async def wait() -> None:
                ready.set()
                await anext(watcher)

            pending = asyncio.create_task(wait())
            await ready.wait()
        async with aclosing(watcher):
            with pytest.raises(WriterUnavailable):
                await asyncio.wait_for(pending, 1)
        with pytest.raises(WriterUnavailable):
            await anext(owner.catchup(scope, initial))

    asyncio.run(check())


@pytest.mark.integration
@pytest.mark.parametrize(
    "damage",
    [
        "ALTER TABLE state DROP COLUMN repair_v1",
        "ALTER TABLE current DROP COLUMN leaf_v1",
        "DROP INDEX repair_paths; ALTER TABLE current DROP COLUMN prefix_v1",
        "ALTER TABLE history DROP COLUMN checksum_v1",
        "DROP TABLE current",
        "DELETE FROM state",
    ],
)
def test_unsupported_journal_is_unchanged(tmp_path: Path, damage: str) -> None:
    """An incomplete journal must not be reopened with a fresh generation."""
    from contextlib import closing

    from projection_kit.storage.journal import Journal

    path = tmp_path / "journal.db"
    with Journal(Ticket, path) as journal:
        journal.apply([edit("a", 1, "saved")], mark=42)
        journal.db.executescript(damage)
        before = list(journal.db.iterdump())

    with pytest.raises(StorageError, match=r"Unsupported SQLite schema|Missing journal generation"):
        Journal(Ticket, path)
    with closing(sqlite3.connect(path)) as db:
        assert list(db.iterdump()) == before


@pytest.mark.integration
@pytest.mark.database
@pytest.mark.parametrize("variable", ["PG_TEST_URL", "MYSQL_TEST_URL"])
def test_server_rejects_incompatible_tables_without_changing_progress(
    variable: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Isolate the four test tables from any journals on this disposable server."""
    import asyncio

    from sqlalchemy import MetaData, select, text

    from projection_kit.storage import server
    from projection_kit.storage.sql import writer

    url = os.getenv(variable)
    if not url:
        pytest.skip("requires disposable server")
    prefix = f"test_{uuid4().hex}_"
    schema = MetaData()
    for table in server.schema.tables.values():
        table.to_metadata(schema, name=prefix + table.name)
    state = schema.tables[prefix + "pk_state"]
    monkeypatch.setattr(server, "schema", schema)
    monkeypatch.setattr(server, "state", state)

    async def check(dsn: str) -> None:
        db = server.database(dsn)
        try:
            await server.install(db)
            await server.install(db)
            async with writer(Ticket, db, "sample"):
                pass
            async with db.begin() as conn:
                await conn.execute(text(f"ALTER TABLE {prefix}pk_log DROP COLUMN checksum_v1"))

            with pytest.raises(StorageError, match=r"Unsupported database schema.*pk_log"):
                await server.install(db)
            with pytest.raises(StorageError, match=r"Unsupported database schema.*pk_log"):
                async with writer(Ticket, db, "sample"):
                    pytest.fail("writer admitted with an incomplete journal")
            async with db.begin() as conn:
                assert await conn.scalar(select(state.c.epoch)) == 1
        finally:
            async with db.begin() as conn:
                await conn.run_sync(schema.drop_all)
            await db.dispose()

    asyncio.run(check(url))
