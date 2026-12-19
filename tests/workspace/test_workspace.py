import asyncio
import os
import sqlite3
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager, closing
from pathlib import Path
from unittest.mock import DEFAULT, patch
from uuid import uuid4

import httpx
import pytest
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from pydantic import BaseModel, Field, create_model
from sqlalchemy.ext.asyncio import create_async_engine

from examples.tickets import Ticket
from projection_kit import ProjectionError, Row, Scope
from projection_kit.configuration.timing import StreamSettings
from projection_kit.configuration.writer import PollSettings
from projection_kit.contracts.catalog import Catalog, FilterField
from projection_kit.contracts.errors import StorageError, WorkspaceUnavailable, WriterUnavailable
from projection_kit.contracts.models import Contract, Cursor
from projection_kit.documents.models import WriteRequest
from projection_kit.documents.repository import DocumentRepository
from projection_kit.ingestion.feed import ChangeFeed
from projection_kit.observability.signals import Telemetry
from projection_kit.publication.engine import Engine
from projection_kit.query.models import Predicate, View
from projection_kit.replica.sqlite import Replica
from projection_kit.storage.journal import Journal
from projection_kit.transport.api import create_multiplex_app
from projection_kit.transport.channels import channel
from projection_kit.transport.write_api import Writer, add_ingestion
from projection_kit.workspace.client import ProjectionClient
from projection_kit.workspace.subscriptions import WorkspaceIdentity
from projection_kit.workspace.worker import BulkReads
from tests.support.host import identify
from tests.support.loopback import serve
from tests.support.workspace import Selection, Source, authorize, grant, session

pytestmark = pytest.mark.integration


def test_contended_second_lock_releases_first_before_opening_replicas(tmp_path: Path) -> None:
    """Partial startup must leave all data files untouched and release earlier locks."""

    async def check() -> None:
        client = session("https://example.test", tmp_path)
        first = client.subscribe("tickets", Ticket, Selection(team="ci"))
        second = client.subscribe("other", Ticket, Selection(team="ci"))
        with closing(sqlite3.connect(second._channel.path + ".owner")) as busy:
            busy.execute("BEGIN IMMEDIATE")
            with pytest.raises(WriterUnavailable):
                async with client:
                    pytest.fail("startup must fail before delivery")
            assert first.status == second.status == "closed"
            with closing(sqlite3.connect(first._channel.path + ".owner", timeout=0)) as freed:
                freed.execute("BEGIN IMMEDIATE")

    asyncio.run(check())
    assert not list(tmp_path.glob("*.sqlite3"))


def test_failed_factory_releases_subscription_and_lock(tmp_path: Path) -> None:
    def broken() -> httpx.AsyncClient:
        raise ValueError("host configuration")

    async def check() -> None:
        for _ in range(2):
            client = ProjectionClient(
                "https://test/v1/sync", directory=tmp_path, identity="a", http_factory=broken
            )
            repo = client.subscribe("tickets", Ticket, Selection(team="ci"))
            with pytest.raises(ValueError, match="host configuration"):
                async with client:
                    pytest.fail("unexpected startup")
            assert repo.status == "closed"
            with pytest.raises(WorkspaceUnavailable):
                await repo.wait_for_change()

    asyncio.run(check())


def test_cancel_before_first_stream_turn_wakes_readiness_waiters(tmp_path: Path) -> None:
    async def check() -> None:
        client = session("https://test", tmp_path)
        repo = client.subscribe("tickets", Ticket, Selection(team="ci"))
        async with asyncio.timeout(5), client:
            worker = client._task
            assert worker is not None
            worker.cancel()
            with pytest.raises(ProjectionError, match=r"tickets .*failed"):
                await client.wait_until_ready(1)
            assert worker.cancelled()
            with pytest.raises(WorkspaceUnavailable):
                await repo.wait_for_change()
        assert repo.status == "closed"

    asyncio.run(check())


def test_close_during_credentials(tmp_path: Path) -> None:
    async def check() -> None:
        waiting = asyncio.Event()

        async def before_request(request: httpx.Request) -> None:
            waiting.set()
            await asyncio.Event().wait()
            raise AssertionError

        for _ in range(2):
            client = ProjectionClient(
                "http://localhost/v1/sync",
                directory=tmp_path,
                identity="a",
                http_factory=lambda: httpx.AsyncClient(
                    trust_env=False, event_hooks={"request": [before_request]}
                ),
            )
            repo = client.subscribe("tickets", Ticket, Selection(team="payments"))
            async with asyncio.timeout(3), client:
                with pytest.raises(ValueError, match="before entering"):
                    client.subscribe("other", Ticket, Selection(team="payments"))
                await waiting.wait()
                with pytest.raises(TimeoutError):
                    await client.wait_until_ready(0)
                status = repo.status
                assert status == "connecting"
                with pytest.raises(RuntimeError):
                    await repo.get("a")
            waiting.clear()
            assert repo.status == "closed"

    asyncio.run(check())


def project(key: str, value: Source) -> Row[Ticket]:
    return Row(key=key, topics=frozenset({"ci"}), value=Ticket(status=value.status))


@asynccontextmanager
async def host(url: str, revoked: asyncio.Event) -> AsyncIterator[str]:
    async def conditional(token: str, q: Selection) -> Scope | None:
        return None if revoked.is_set() else await grant(token, q)

    async with AsyncExitStack() as stack:
        db = create_async_engine(url)
        stack.push_async_callback(db.dispose)
        repo = DocumentRepository(Source, db, partition=uuid4().hex, collection="tickets")
        await repo.install()
        engine = Engine(
            stack.enter_context(closing(Journal(Ticket, retention=1))), capacity=1, chunk_size=1
        )
        reader = await stack.enter_async_context(db.connect())
        feed = ChangeFeed(engine, repo.source(reader), project)
        await repo.upsert("seed", Source(status="existing" * 512, private="hidden"))
        await feed.drain()
        catalog = Catalog.from_model(Ticket, include={"status"})
        app = create_multiplex_app(
            [
                channel("tickets", engine, Selection, conditional, catalog=catalog),
                channel("other", engine, Selection, grant, catalog=catalog),
            ],
            identify=identify,
            signing_key=b"x" * 32,
            timing=StreamSettings(heartbeat=0.1),
        )
        add_ingestion(app, repo, authorize, identify=identify, drain=feed.drain)
        assert "WriteRequest" in str(app.openapi()["paths"][PATH])
        async with serve(app) as endpoint:
            yield endpoint


PATH = "/v1/collections/tickets/records"
AUTH = {"Authorization": "Bearer write"}


def batch(rid: str, key: str, status: str | None) -> dict[str, object]:
    value = {"status": status, "private": "hidden"} if status else None
    return {"request_id": rid, "records": [{"key": key, "value": value}]}


async def check_writes(http: httpx.AsyncClient) -> None:
    body = batch("r1", "a", "old")
    assert (await http.post(PATH, json=body)).status_code == 401
    assert (
        await http.post(PATH, json=body, headers={"Authorization": "Bearer read"})
    ).status_code == 403
    assert (
        await http.post(PATH, json=batch("r", "protected", "new"), headers=AUTH)
    ).status_code == 403
    invalid = {**body, "records": [{"key": "a"}]}
    assert (await http.post(PATH, json=invalid, headers=AUTH)).status_code == 422
    response = await http.post(PATH, json=body, headers=AUTH)
    assert response.status_code == 200
    assert (await http.post(PATH, json=body, headers=AUTH)).json() == response.json()
    assert (await http.post(PATH, json=batch("r1", "a", "new"), headers=AUTH)).status_code == 409


@pytest.mark.parametrize(
    "variable",
    [
        None,
        pytest.param("PG_TEST_URL", marks=pytest.mark.database),
        pytest.param("MYSQL_TEST_URL", marks=pytest.mark.database),
    ],
)
def test_host_to_workspace(tmp_path: Path, variable: str | None) -> None:
    database = os.getenv(variable) if variable else f"sqlite+aiosqlite:///{tmp_path}/db"
    if not database:
        pytest.skip("requires disposable server")

    async def check() -> None:
        revoked = asyncio.Event()
        workspace = tmp_path / "workspace"
        query = Selection(team="ci")
        async with (
            asyncio.timeout(10),
            host(database, revoked) as url,
            httpx.AsyncClient(base_url=url, trust_env=False) as http,
        ):
            await check_writes(http)
            client = session(url, workspace)
            tickets = client.subscribe("tickets", Ticket, query)
            other = client.subscribe("other", Ticket, query, indexes=("status",))
            async with client:
                await client.wait_until_ready()
                await client.wait_until_ready(0)
                assert len(await tickets.read()) == 2
                duplicate = session(url, workspace)
                duplicate.subscribe("tickets", Ticket, query)
                with pytest.raises(WriterUnavailable):
                    async with duplicate:
                        pytest.fail()
                view = View(filter=Predicate(field="status", op="eq", value="new"))
                assert not await tickets.read(view)
                assert (
                    await http.post(PATH, json=batch("r2", "a", "new"), headers=AUTH)
                ).is_success
                for repo in (tickets, other):
                    while repo.sequence != 3:
                        await repo.wait_for_change()
                assert (await tickets.get("a")) == project(
                    "a", Source(status="new", private="unused")
                )
                assert await tickets.read(view) == await other.read(view)
                revoked.set()
                while tickets.status != "denied":
                    await tickets.wait_for_change()
                with pytest.raises(RuntimeError):
                    await tickets.get("a")
                assert (await http.post(PATH, json=batch("r3", "a", None), headers=AUTH)).is_success
                while other.sequence != 4:
                    await other.wait_for_change()
                assert other.status == "ready" and await other.get("a") is None
            assert all(b"hidden" not in p.read_bytes() for p in workspace.glob("*.sqlite3"))
            managed: list[str] = []
            for path in workspace.glob("*.sqlite3"):
                with closing(sqlite3.connect(path)) as conn:
                    managed.extend(
                        name
                        for _, name, *_ in conn.execute("PRAGMA index_list(items)")
                        if name.startswith("pk_field_")
                    )
            assert len(managed) == 1
            assert (
                await http.post(PATH, json=batch("r4", "b", "updated"), headers=AUTH)
            ).is_success
            assert (await http.post(PATH, json=batch("r5", "b", "again"), headers=AUTH)).is_success
            restarted = session(url, workspace)
            local = restarted.subscribe("other", Ticket, query)
            with patch.object(
                Replica, "_repair", autospec=True, side_effect=Replica._repair
            ) as applied:
                async with restarted:
                    await restarted.wait_until_ready()
                    assert {r.key for r in await local.read()} == {"b", "seed"}
                    await restarted.close(clear=True)
                applied.assert_called_once()

    reader = InMemoryMetricReader()
    meters = MeterProvider(metric_readers=[reader])
    try:
        with Telemetry(meter_provider=meters).activate():
            asyncio.run(check())
        data = reader.get_metrics_data()
        assert data is not None
        names = {
            metric.name
            for resource in data.resource_metrics
            for scope in resource.scope_metrics
            for metric in scope.metrics
        }
        assert {
            "projection.workspace_ready.duration",
            "projection.readiness_wait.duration",
            "projection.snapshot_install.duration",
            "projection.snapshot_verify.duration",
            "projection.frame_decode.duration",
            "projection.workspace_indexes.duration",
            "projection.commit_to_replica.duration",
            "projection.replica.duration",
            "projection.frame.duration",
            "projection.subscriber.backlog",
            "projection.subscriber.sequence_lag",
        } <= names
    finally:
        meters.shutdown()


@pytest.mark.parametrize("expired", [False, True])
def test_repair_retry_and_expired_answer(
    tmp_path: Path, expired: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    from projection_kit.recovery import stream

    async def check() -> None:
        query = Selection(team="ci")
        workspace = tmp_path / "local"
        async with (
            asyncio.timeout(10),
            host(f"sqlite+aiosqlite:///{tmp_path}/db", asyncio.Event()) as url,
            httpx.AsyncClient(base_url=url, trust_env=False) as http,
        ):
            first = session(url, workspace)
            first.subscribe("tickets", Ticket, query)
            first.subscribe("other", Ticket, query)
            async with first:
                await first.wait_until_ready()
            for i in range(2):
                response = await http.post(PATH, json=batch(f"r{i}", "a", f"edit{i}"), headers=AUTH)
                response.raise_for_status()

            if expired:
                monkeypatch.setattr(stream, "ANSWER_SECONDS", 0)
            conflicts: list[int] = []

            async def check_response(response: httpx.Response) -> None:
                if response.is_error:
                    await response.aread()
                    conflicts.append(response.status_code)
                    response.raise_for_status()

            requests: list[httpx.Request] = []

            async def capture(request: httpx.Request) -> None:
                requests.append(request)

            client = ProjectionClient(
                url + "/v1/sync",
                identity="testing:me",
                directory=workspace,
                timing=StreamSettings(heartbeat=0.1, read_timeout=12),
                http_factory=lambda: httpx.AsyncClient(
                    headers={"Authorization": "Bearer read", "Accept": "application/json"},
                    timeout=httpx.Timeout(4, connect=2, pool=3),
                    event_hooks={"request": [capture], "response": [check_response]},
                    trust_env=False,
                ),
            )
            tickets = client.subscribe("tickets", Ticket, query)
            other = client.subscribe("other", Ticket, query)
            with patch.object(
                stream,
                "_patch",
                wraps=stream._patch,
                side_effect=[WriterUnavailable("retry"), DEFAULT, DEFAULT],
            ) as attempts:
                async with client:
                    await client.wait_until_ready()
                    assert tickets.sequence == other.sequence == 3
                    assert await tickets.read() == await other.read()
                    row = await tickets.get("a")
                    assert row and row.value.status == "edit1"
                    if expired:
                        assert conflicts == [409, 409]
                        assert len(requests) == 3  # Both channels recovered on the original stream.
                        assert not attempts.called
                        return
                    answers = [call.args[3] for call in attempts.call_args_list]
                    assert len(answers) == len({a.nonce for a in answers}) == 3
                    assert len({a.request_id for a in answers}) == 1
                    assert {a.projection for a in answers} == {"tickets", "other"}
                    sync, *repairs = requests
                    assert sync.headers["accept"] == "text/event-stream"
                    assert sync.extensions["timeout"]["read"] == 12
                    assert all(r.extensions["timeout"]["read"] == 4 for r in repairs)
                    assert len(repairs) == 3
                    assert all(r.headers["accept"] == "application/json" for r in repairs)
                    for request in requests:
                        timeout = request.extensions["timeout"]
                        assert (timeout["connect"], timeout["pool"], timeout["write"]) == (2, 3, 4)

    asyncio.run(check())


@pytest.mark.parametrize("status", [429, 503, 401])
def test_workspace_session_refresh(tmp_path: Path, status: int) -> None:
    async def check() -> None:
        attempts = 0

        async def refresh(request: httpx.Request) -> None:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                request = httpx.Request("GET", "https://example.test/session")
                httpx.Response(status, request=request).raise_for_status()
            request.headers["Authorization"] = "Bearer read"

        database = f"sqlite+aiosqlite:///{tmp_path}/db"
        async with asyncio.timeout(5), host(database, asyncio.Event()) as url:
            client = ProjectionClient(
                url + "/v1/sync",
                identity="reader",
                directory=tmp_path,
                http_factory=lambda: httpx.AsyncClient(
                    trust_env=False, event_hooks={"request": [refresh]}
                ),
            )
            tickets = client.subscribe("tickets", Ticket, Selection(team="ci"))
            async with client:
                if status == 401:
                    with pytest.raises(ProjectionError):
                        await client.wait_until_ready()
                    assert attempts == 1
                    assert tickets.status == "failed"
                else:
                    await client.wait_until_ready()
                    assert attempts == 2
                    assert await tickets.get("seed") is not None

    asyncio.run(check())


def test_live_reads_require_continuous_readiness(tmp_path: Path) -> None:
    async def check() -> None:
        database = f"sqlite+aiosqlite:///{tmp_path}/db"
        async with asyncio.timeout(5), host(database, asyncio.Event()) as url:
            client = session(url, tmp_path)
            tickets = client.subscribe("tickets", Ticket, Selection(team="ci"))
            async with client:
                await client.wait_until_ready()
                assert await tickets.get("missing", require_ready=True) is None
                confirmed = await tickets.read(require_ready=True)
                assert confirmed

                # Suspend an actual SQLite read after it checks the subscription.
                async with client._worker.gate:
                    pending = asyncio.create_task(tickets.read(require_ready=True))
                    await asyncio.sleep(0)
                    client._state("tickets", "offline")
                    client._state("tickets", "ready")
                with pytest.raises(WorkspaceUnavailable):
                    await pending

                async with client._worker.gate:
                    replaced = asyncio.create_task(tickets.get("seed", require_ready=True))
                    await asyncio.sleep(0)
                    assert tickets.catalog is not None
                    tickets._channel.catalog = tickets.catalog.model_copy()
                with pytest.raises(WorkspaceUnavailable):
                    await replaced

                client._state("tickets", "offline")
                with pytest.raises(WorkspaceUnavailable):
                    await tickets.get("seed", require_ready=True)
                assert await tickets.read() == confirmed

    asyncio.run(check())


def test_idle_heartbeats_do_not_wake_change_waiters(tmp_path: Path) -> None:
    async def check() -> None:
        database = f"sqlite+aiosqlite:///{tmp_path}/db"
        async with asyncio.timeout(5), host(database, asyncio.Event()) as url:
            client = session(url, tmp_path)
            tickets = client.subscribe("tickets", Ticket, Selection(team="ci"))
            async with client, httpx.AsyncClient(base_url=url, trust_env=False) as http:
                await client.wait_until_ready()
                first = tickets.sequence
                waiter = asyncio.create_task(tickets.wait_for_change())
                try:
                    # A second grant refresh means the previous heartbeat was delivered.
                    original = grant
                    refreshes: asyncio.Queue[None] = asyncio.Queue()

                    async def refresh(token: str, query: Selection) -> Scope | None:
                        refreshes.put_nowait(None)
                        return await original(token, query)

                    with patch(__name__ + ".grant", refresh):
                        await refreshes.get()
                        await refreshes.get()
                    assert tickets.sequence == first
                    assert not waiter.done()
                    response = await http.post(PATH, json=batch("edit", "a", "new"), headers=AUTH)
                    response.raise_for_status()
                    await waiter
                    assert tickets.sequence != first
                finally:
                    waiter.cancel()
                    await asyncio.gather(waiter, return_exceptions=True)

    asyncio.run(check())


def test_watches_observe_commits_and_interruptions_while_paused(tmp_path: Path) -> None:
    async def check() -> None:
        database = f"sqlite+aiosqlite:///{tmp_path}/db"
        async with asyncio.timeout(6), host(database, asyncio.Event()) as url:
            client = session(url, tmp_path)
            tickets = client.subscribe("tickets", Ticket, Selection(team="ci"))
            async with client, httpx.AsyncClient(base_url=url, trust_env=False) as http:
                await client.wait_until_ready()
                view = View(filter=Predicate(field="status", op="eq", value="new"))
                paused = tickets.watch(view)
                active = tickets.watch(view)
                assert await anext(paused) == ()
                assert await anext(active) == ()
                pending = asyncio.ensure_future(anext(active))
                response = await http.post(PATH, json=batch("first", "a", "new"), headers=AUTH)
                response.raise_for_status()
                assert [row.key for row in await pending] == ["a"]
                assert await anext(paused) == await tickets.read(view)

                # Disconnect and restore at the same sequence while both consumers are paused.
                client._state("tickets", "offline")
                client._state("tickets", "ready")
                for watch in (active, paused):
                    with pytest.raises(WorkspaceUnavailable):
                        await anext(watch)
                fresh = tickets.watch(view)
                assert await anext(fresh) == await tickets.read(view)
                await fresh.aclose()

    asyncio.run(check())


@pytest.mark.parametrize(("limit", "queries_per_pair"), [(50, 1), (10_000, 2)])
def test_overlapping_watches_share_sql_only(
    tmp_path: Path, limit: int, queries_per_pair: int
) -> None:
    class MutableTicket(BaseModel):
        status: str

    async def check() -> None:
        database = f"sqlite+aiosqlite:///{tmp_path}/db"
        async with asyncio.timeout(6), host(database, asyncio.Event()) as url:
            client = session(url, tmp_path)
            tickets = client.subscribe("tickets", MutableTicket, Selection(team="ci"))
            async with client:
                await client.wait_until_ready()
                queries: list[str] = []

                def trace(sql: str) -> None:
                    if sql.startswith("SELECT") and "FROM items WHERE" in sql and "ORDER BY" in sql:
                        queries.append(sql)

                await client._worker.call(tickets._replica.db.set_trace_callback, trace)
                watches = [tickets.watch(View(limit=limit)) for _ in range(3)]
                async with client._worker.gate:
                    cancelled, first, second = [
                        asyncio.ensure_future(anext(watch)) for watch in watches
                    ]
                    await asyncio.sleep(0)
                    cancelled.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await cancelled
                left, right = await asyncio.gather(first, second)
                assert left == right and len(queries) == queries_per_pair
                left[0].value.status = "local mutation"
                assert right[0].value.status != "local mutation"

                # A repair can change rows without advancing the sequence.
                client._state("tickets", "ready")
                updated = await asyncio.gather(anext(watches[1]), anext(watches[2]))
                assert all(rows == right for rows in updated)
                assert len(queries) == 2 * queries_per_pair
                fresh = tickets.watch(View(limit=limit))
                assert await anext(fresh) == right
                assert len(queries) == 2 * queries_per_pair + 1
                for watch in (*watches, fresh):
                    await watch.aclose()

    asyncio.run(check())


class TicketWithOwner(Contract):
    status: str
    owner: str


class TicketWithOptionalField(Ticket):
    removed: str = ""


class NumericTicket(Contract):
    status: int


def test_overlapping_watches_distinguish_boolean_and_numeric_filters(tmp_path: Path) -> None:
    async def check() -> None:
        with Journal(NumericTicket) as journal:
            catalog = Catalog.from_model(NumericTicket, include={"status"})
            app = create_multiplex_app(
                [channel("tickets", Engine(journal), Selection, grant, catalog=catalog)],
                identify=identify,
                signing_key=b"x" * 32,
            )
            async with asyncio.timeout(5), serve(app) as url:
                client = session(url, tmp_path)
                tickets = client.subscribe("tickets", NumericTicket, Selection(team="ci"))
                async with client:
                    await client.wait_until_ready()
                    valid = tickets.watch(View(filter=Predicate(field="status", op="eq", value=1)))
                    invalid = tickets.watch(
                        View(filter=Predicate(field="status", op="eq", value=True))
                    )
                    async with client._worker.gate:
                        first = asyncio.ensure_future(anext(valid))
                        second = asyncio.ensure_future(anext(invalid))
                        await asyncio.sleep(0)
                    assert await first == ()
                    with pytest.raises(ValueError, match="invalid field operand"):
                        await second
                    await valid.aclose()
                    await invalid.aclose()

    asyncio.run(check())


@pytest.mark.parametrize(
    ("model", "indexes"),
    [
        (TicketWithOptionalField, ("removed",)),
        (NumericTicket, ()),
        (TicketWithOwner, ()),
    ],
)
def test_bad_local_schema_only_fails_its_subscription(
    tmp_path: Path,
    model: type[Ticket] | type[NumericTicket] | type[TicketWithOwner],
    indexes: tuple[str, ...],
) -> None:
    async def check() -> None:
        database = f"sqlite+aiosqlite:///{tmp_path}/db"
        async with asyncio.timeout(6), host(database, asyncio.Event()) as url:
            client = session(url, tmp_path)
            query = Selection(team="ci")
            tickets = client.subscribe("tickets", model, query, indexes=indexes)
            other = client.subscribe("other", Ticket, query, indexes=("status",))
            async with client, httpx.AsyncClient(base_url=url, trust_env=False) as http:
                with pytest.raises(ProjectionError) as caught:
                    await client.wait_until_ready()
                assert isinstance(caught.value.__cause__, ValueError)
                assert tickets.status == "failed"
                with pytest.raises(WorkspaceUnavailable):
                    await tickets.read()
                while other.status != "ready":
                    await other.wait_for_change()
                watch = other.watch(View(filter=Predicate(field="status", op="eq", value="new")))
                assert await anext(watch) == ()
                response = await http.post(PATH, json=batch("first", "a", "new"), headers=AUTH)
                response.raise_for_status()
                assert [row.key for row in await anext(watch)] == ["a"]
                await watch.aclose()

    asyncio.run(check())


def test_registration_checks_model_and_index_paths_before_opening(tmp_path: Path) -> None:
    client = session("https://example.org", tmp_path)
    query = Selection(team="ci")
    with pytest.raises(TypeError, match="concrete Pydantic"):
        client.subscribe("tickets", BaseModel, query)
    with pytest.raises(ValueError, match="removed"):
        client.subscribe("tickets", Ticket, query, indexes=("removed",))

    class Mixed(BaseModel):
        i: str
        d: str
        fields: dict[str, str | int]

    # Both individual letters would be valid paths if a bare string were split.
    with pytest.raises(ValueError):
        client.subscribe("tickets", Mixed, query, indexes="id")  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        client.subscribe("tickets", Mixed, query, indexes=("fields.bad-key",))
    client.subscribe("tickets", Mixed, query, indexes=("fields.rank",))
    assert not list(tmp_path.iterdir())


def test_registration_rejects_lossy_queries_and_duplicate_indexes(tmp_path: Path) -> None:
    class Hidden(BaseModel):
        team: str = Field(default="all", exclude=True)

    client = session("https://example.org", tmp_path)
    with pytest.raises(ValueError, match="round-trip"):
        client.subscribe("tickets", Ticket, Hidden(team="red"))
    with pytest.raises(ValueError, match="duplicate index"):
        client.subscribe("tickets", Ticket, Selection(team="red"), indexes=("status", "status"))
    client.subscribe("tickets", Ticket, Selection(team="red"))


def test_alias_only_query_uses_wire_identity(tmp_path: Path) -> None:
    class Aliased(BaseModel):
        team: str = Field(alias="teamId")

    class Wire(BaseModel):
        teamId: str

    def path(query: BaseModel) -> str:
        return (
            session("https://example.org", tmp_path)
            .subscribe("tickets", Ticket, query)
            ._channel.path
        )

    assert path(Aliased(teamId="red")) == path(Wire(teamId="red"))
    assert path(Aliased(teamId="red")) != path(Aliased(teamId="blue"))


def test_registration_validates_catalog() -> None:
    with closing(Journal(Ticket)) as journal:
        for field in (
            FilterField(key="statsu", label="Status", kind="string", operators=("eq",)),
            FilterField(key="status", label="Status", kind="number", operators=("eq",)),
        ):
            catalog = Catalog(fields=(field,))
            with pytest.raises(ValueError, match=field.key):
                channel("tickets", Engine(journal), Selection, grant, catalog=catalog)


@pytest.mark.parametrize(
    ("model", "stem"),
    [
        (Ticket, "77b280068bf1a9134d67f557d2fc2676c730f796926ad2393083605753cdafe9"),
        (Cursor, "6c6ccc34399804e2aad43c2125181865d01c6097dff3593fc9df329e5bfcf621"),
        (PollSettings, "a501f0936525cab9dc918a36f3fc96d278206bcb11877b303c429e4cbc45d165"),
        (View, "cf6df5684a6ac1442df46f8bd5747cd02466fbd69a34b2ef3f7ec0aeec15dac3"),
    ],
)
def test_replica_filenames_use_defining_model_modules(
    tmp_path: Path, model: type[BaseModel], stem: str
) -> None:
    # Each key includes the defining module and qualified name, including kit models.
    client = session("https://example.test", tmp_path)
    repo = client.subscribe("tickets", model, Selection(team="ci"))
    assert Path(repo._channel.path) == tmp_path / f"{stem}.sqlite3"


def test_replica_identity_distinguishes_modules_and_qualified_names(tmp_path: Path) -> None:
    def path(model: type[BaseModel]) -> str:
        client = session("https://example.test", tmp_path)
        return client.subscribe("tickets", model, Selection(team="ci"))._channel.path

    first = create_model("Issue", __module__="app.tickets")
    second = create_model("Issue", __module__="app.incidents")
    assert path(first) == path(first)
    assert path(first) != path(second)

    class External:
        class Issue(BaseModel):
            pass

    class Internal:
        class Issue(BaseModel):
            pass

    assert path(External.Issue) != path(Internal.Issue)


def test_subscription_identity_across_restarts() -> None:
    import subprocess
    import sys

    code = """
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated
from pydantic import Field, RootModel
from tests.support.workspace import session
from examples.tickets import Ticket
from projection_kit.contracts.models import Contract
@dataclass
class Options:
    tags: Annotated[frozenset[str], Field(alias="wireTags")]
    order: Annotated[list[str], Field(alias="wireOrder")]

class Query(Contract):
    options: Options
    teams: frozenset[str]
    groups: frozenset[frozenset[str]]
    wrapped: RootModel[frozenset[str]]
client = session("https://example.org",Path("."))
teams = frozenset(["abc","def","ghi","jkl"])
options = Options(frozenset(["alpha","beta","gamma","delta"]), ORDER)
query = Query(teams=teams, groups=frozenset([teams]), wrapped=teams, options=options)
repo = client.subscribe("tickets", Ticket, query)
print(repo._channel.path)
"""

    def path(seed: int, order: list[str]) -> bytes:
        return subprocess.check_output(
            [sys.executable, "-c", code.replace("ORDER", repr(order))],
            env={**os.environ, "PYTHONHASHSEED": str(seed)},
            timeout=15,
        )

    assert path(1, ["a", "b"]) == path(2, ["a", "b"]) != path(2, ["b", "a"])


def test_workspace_identity_and_registration(tmp_path: Path) -> None:
    def path(tenant: str, url: str = "https://example.org/sync") -> str:
        identity = WorkspaceIdentity(
            environment="prod",
            tenant=tenant,
            principal="alice",
            policy_version="1",
            schema_version="1",
        )
        client = ProjectionClient(
            url,
            identity=identity,
            directory=tmp_path,
            http_factory=httpx.AsyncClient,
        )
        query = Selection(team="ci")
        for invalid in (" ", "two-words", "a" * 65):
            with pytest.raises(ValueError, match="channel name"):
                client.subscribe(invalid, Ticket, query)
        repo = client.subscribe("builds", Ticket, query)
        with pytest.raises(ValueError, match="duplicate subscription"):
            client.subscribe("builds", Ticket, query)
        return repo._channel.path

    assert path("one") == path("one") != path("two")
    assert path("one") != path("one", "https://example.org:8443/sync")
    assert path("one") != path("one", "https://example.org/v1/sync")
    with pytest.raises(ValueError, match="blank"):
        path(" ")


@pytest.mark.parametrize("trigger", ["logout", "denial", "hook"])
def test_cleanup_attempts_every_replica_after_storage_failure(tmp_path: Path, trigger: str) -> None:
    async def check() -> None:
        database = f"sqlite+aiosqlite:///{tmp_path}/db"
        async with asyncio.timeout(8), host(database, asyncio.Event()) as url:
            client = session(url, tmp_path)
            tickets = client.subscribe("tickets", Ticket, Selection(team="ci"))
            other = client.subscribe("other", Ticket, Selection(team="ci"))
            async with client:
                await client.wait_until_ready()
                assert await tickets.get("seed") and await other.get("seed")
                with closing(sqlite3.connect(tickets._channel.path)) as db:
                    db.execute(
                        "CREATE TRIGGER block BEFORE DELETE ON items "
                        "BEGIN SELECT RAISE(ABORT, 'blocked'); END"
                    )
                if trigger == "logout":
                    with pytest.raises(StorageError) as failure:
                        await client.close(clear=True)
            if trigger != "logout":

                async def logout_hook(response: httpx.Response) -> None:
                    await denied.close(clear=True)

                denied = ProjectionClient(
                    url + "/v1/sync",
                    identity="testing:me",
                    directory=tmp_path,
                    http_factory=lambda: httpx.AsyncClient(
                        transport=httpx.MockTransport(lambda _: httpx.Response(403)),
                        event_hooks={"response": [logout_hook]} if trigger == "hook" else None,
                    ),
                )
                denied.subscribe("tickets", Ticket, Selection(team="ci"))
                denied.subscribe("other", Ticket, Selection(team="ci"))
                with pytest.raises(StorageError) as failure:
                    async with denied:
                        with pytest.raises(ProjectionError):
                            await denied.wait_until_ready()
            assert isinstance(failure.value.__cause__, sqlite3.IntegrityError)
            with Replica(Ticket, tickets._channel.path) as failed:
                assert failed.get("seed") and failed.resume
            with Replica(Ticket, other._channel.path) as cleared:
                assert cleared.get("seed") is None
                assert cleared.resume is None

    asyncio.run(check())


def test_bulk_read_budget_is_held_until_worker_finishes(tmp_path: Path) -> None:
    """Cancelling a client wait cannot release a running SQLite read's slot."""
    from threading import Event

    from projection_kit.query.sqlite import read

    async def check() -> None:
        slots = BulkReads(1)
        queued = asyncio.Event()
        calls = 0
        busy, release = asyncio.Event(), Event()
        loop = asyncio.get_running_loop()

        wait = slots.changed.wait

        def waiting(timeout: float | None = None) -> bool:
            loop.call_soon_threadsafe(queued.set)
            return wait(timeout)

        def controlled(
            replica: Replica[Ticket], catalog: Catalog, view: View
        ) -> tuple[Row[Ticket], ...]:
            nonlocal calls
            if view.limit == 10_000:
                calls += 1
                loop.call_soon_threadsafe(busy.set)
                assert release.wait(5)
            return read(replica, catalog, view)

        async with (
            asyncio.timeout(10),
            host(f"sqlite+aiosqlite:///{tmp_path}/db", asyncio.Event()) as url,
            AsyncExitStack() as stack,
        ):
            clients = [session(url, tmp_path / str(i)) for i in range(2)]
            first, second = [
                client.subscribe("tickets", Ticket, Selection(team="ci")) for client in clients
            ]
            for client in clients:
                await stack.enter_async_context(client)
                await client.wait_until_ready()
            with (
                patch("projection_kit.workspace.worker.bulk_reads", slots),
                patch("projection_kit.workspace.client.read", controlled),
                patch.object(slots.changed, "wait", waiting),
            ):
                task = asyncio.create_task(first.read(View(limit=10_000)))
                try:
                    await busy.wait()
                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await task
                    assert slots.available == 0
                    pending = asyncio.create_task(second.read(View(limit=10_000)))
                    await queued.wait()
                    pending.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await pending
                    # Queued cancellation frees this worker before the other slot opens.
                    assert await asyncio.wait_for(second.read(View(limit=50)), 2)
                    assert calls == 1
                finally:
                    release.set()
                assert await first.read()
                assert await second.read(View(limit=10_000))
                assert calls == 2 and slots.available == 1

                # Close must withdraw the queued query without borrowing a slot.
                queued.clear()
                with slots.slot(lambda: False):
                    pending = asyncio.create_task(second.read(View(limit=10_000)))
                    await queued.wait()
                    closing = asyncio.create_task(clients[1].close())
                    _, blocked = await asyncio.wait([pending, closing], timeout=2)
                await closing
                with pytest.raises(WorkspaceUnavailable):
                    await pending
                assert not blocked and calls == 2 and slots.available == 1

    asyncio.run(check())


def test_logout_joins_in_progress_shutdown(tmp_path: Path) -> None:
    async def check() -> None:
        async with (
            asyncio.timeout(8),
            host(f"sqlite+aiosqlite:///{tmp_path}/db", asyncio.Event()) as url,
        ):
            client = session(url, tmp_path)
            repo = client.subscribe("tickets", Ticket, Selection(team="ci"))
            entered, release, requested = asyncio.Event(), asyncio.Event(), asyncio.Event()

            async def pause() -> None:
                entered.set()
                await release.wait()

            async def logout() -> None:
                requested.set()
                await client.close(clear=True)

            async with client:
                await client.wait_until_ready()
                assert await repo.get("seed")
                client._stack.push_async_callback(pause)
                first = asyncio.create_task(client.close())
                await entered.wait()
                second = asyncio.create_task(logout())
                try:
                    await requested.wait()
                    assert not second.done()
                    for _ in range(2):
                        first.cancel()
                        await asyncio.sleep(0)
                        assert not first.done()
                finally:
                    release.set()
                    with pytest.raises(asyncio.CancelledError):
                        await first
                    await second
                await client.close(clear=True)
            with Replica(Ticket, repo._channel.path) as reopened:
                assert reopened.get("seed") is None and reopened.resume is None

    asyncio.run(check())


@pytest.mark.parametrize("logout", [False, True])
def test_logout_after_stream_failure(tmp_path: Path, logout: bool) -> None:
    """Even eager shutdown must see the clear request before it releases files."""

    async def check() -> None:
        client = ProjectionClient(
            "https://test/v1/sync",
            directory=tmp_path,
            identity="a",
            http_factory=lambda: httpx.AsyncClient(
                transport=httpx.MockTransport(lambda _: httpx.Response(400))
            ),
        )
        client.subscribe("tickets", Ticket, Selection(team="ci"))
        async with asyncio.timeout(5), client:
            with pytest.raises(ProjectionError):
                await client.wait_until_ready()
            loop = asyncio.get_running_loop()
            factory = loop.get_task_factory()
            loop.set_task_factory(asyncio.eager_task_factory)
            try:
                await client.close(clear=logout)
            finally:
                loop.set_task_factory(factory)
        if not logout:
            with pytest.raises(ProjectionError, match="clear=True"):
                await client.close(clear=True)

    asyncio.run(check())


@pytest.mark.parametrize("clear", [False, True])
def test_close_interrupts_workspace_entry(tmp_path: Path, clear: bool) -> None:
    async def check() -> None:
        entering = asyncio.Event()
        requests: list[httpx.Request] = []

        class Opening(httpx.AsyncClient):
            async def __aenter__(self) -> "Opening":
                entering.set()
                await asyncio.Event().wait()
                return self

        def dispatch(request: httpx.Request) -> httpx.Response:
            requests.append(request)
            return httpx.Response(400)

        client = ProjectionClient(
            "https://test/sync",
            identity="a",
            directory=tmp_path,
            http_factory=lambda: Opening(transport=httpx.MockTransport(dispatch)),
        )
        repo = client.subscribe("tickets", Ticket, Selection(team="ci"))
        async with asyncio.timeout(5):
            entry = asyncio.create_task(client.__aenter__())
            await entering.wait()
            await client.close(clear=clear)
            with pytest.raises(asyncio.CancelledError):
                await entry
            assert repo.status == "closed" and not requests
            with Replica(Ticket, repo._channel.path) as replica:
                assert replica.resume is None

    asyncio.run(check())


def test_response_hook_can_request_logout(tmp_path: Path) -> None:
    async def check() -> None:
        called = asyncio.Event()

        async def logout(response: httpx.Response) -> None:
            called.set()
            await client.close(clear=True)

        client = ProjectionClient(
            "https://test/sync",
            identity="a",
            directory=tmp_path,
            http_factory=lambda: httpx.AsyncClient(
                transport=httpx.MockTransport(lambda _: httpx.Response(401)),
                event_hooks={"response": [logout]},
            ),
        )
        repo = client.subscribe("tickets", Ticket, Selection(team="ci"))
        async with asyncio.timeout(5), client:
            await called.wait()
            while repo.status != "closed":
                await repo.wait_for_change()
        # A late clear would raise if the hook had not requested logout.
        await client.close(clear=True)

    asyncio.run(check())


@pytest.mark.parametrize("shutdown", [False, True])
def test_interrupted_stream_revokes_readiness_before_cleanup(
    tmp_path: Path, shutdown: bool
) -> None:
    async def check() -> None:
        entered, release = asyncio.Event(), asyncio.Event()
        async with (
            asyncio.timeout(6),
            host(f"sqlite+aiosqlite:///{tmp_path}/db", asyncio.Event()) as url,
        ):
            client = session(url, tmp_path)
            repo = client.subscribe("tickets", Ticket, Selection(team="ci"))
            async with client:
                await client.wait_until_ready()
                assert client._task is not None
                worker = client._task
                waiter = asyncio.create_task(repo.wait_for_change())
                await asyncio.sleep(0)
                closing = None
                try:
                    if shutdown:
                        close = httpx.Response.aclose

                        async def delayed(response: httpx.Response) -> None:
                            entered.set()
                            await release.wait()
                            await close(response)

                        with patch.object(httpx.Response, "aclose", delayed):
                            closing = asyncio.create_task(client.close())
                            await entered.wait()
                    else:
                        worker.cancel()
                        with pytest.raises(asyncio.CancelledError):
                            await worker
                    assert repo.status == ("closed" if shutdown else "failed")
                    with pytest.raises(ProjectionError):
                        await client.wait_until_ready(0)
                    with pytest.raises(WorkspaceUnavailable):
                        await repo.read(require_ready=True)
                    await waiter
                finally:
                    release.set()
                    waiter.cancel()
                    await asyncio.gather(waiter, return_exceptions=True)
                    if closing:
                        await closing

    asyncio.run(check())


def test_snapshot_waits_for_bulk_slot_and_records_timeout(tmp_path: Path) -> None:
    async def check() -> None:
        slots = BulkReads(1)
        queued = asyncio.Event()
        loop = asyncio.get_running_loop()
        wait = slots.changed.wait

        def waiting(timeout: float | None = None) -> bool:
            loop.call_soon_threadsafe(queued.set)
            return wait(timeout)

        async with (
            asyncio.timeout(10),
            host(f"sqlite+aiosqlite:///{tmp_path}/db", asyncio.Event()) as url,
        ):
            client = session(url, tmp_path / "workspace")
            repo = client.subscribe("tickets", Ticket, Selection(team="ci"))
            with (
                patch("projection_kit.workspace.worker.bulk_reads", slots),
                patch.object(slots.changed, "wait", waiting),
            ):
                queued_client = session(url, tmp_path / "queued")
                pending = queued_client.subscribe("tickets", Ticket, Selection(team="ci"))
                async with queued_client:
                    with slots.slot(lambda: False):
                        await queued.wait()
                        closing = asyncio.create_task(queued_client.close())
                        done, _ = await asyncio.wait({closing}, timeout=2)
                        assert done and pending.status == "closed" and slots.available == 0
                    await closing
                queued.clear()
                async with client:
                    with slots.slot(lambda: False):
                        await queued.wait()
                        assert repo.sequence is None
                        with pytest.raises(TimeoutError):
                            await client.wait_until_ready(0)
                    await client.wait_until_ready()
                    await client.wait_until_ready(0)
                    assert repo.sequence == 1
            assert slots.available == 1

    reader = InMemoryMetricReader()
    meters = MeterProvider(metric_readers=[reader])
    try:
        with Telemetry(meter_provider=meters).activate():
            asyncio.run(check())
        data = reader.get_metrics_data()
        assert data is not None
        counts = {
            (metric.name, (point.attributes or {}).get("outcome")): point.count
            for resource in data.resource_metrics
            for scope in resource.scope_metrics
            for metric in scope.metrics
            if metric.name
            in {"projection.workspace_ready.duration", "projection.readiness_wait.duration"}
            for point in metric.data.data_points
            if hasattr(point, "count")
        }
        assert counts == {
            ("projection.workspace_ready.duration", None): 1,
            ("projection.readiness_wait.duration", "timeout"): 1,
            ("projection.readiness_wait.duration", "ok"): 2,
        }
    finally:
        meters.shutdown()


def test_close_joins_admitted_snapshot_before_releasing_slot(tmp_path: Path) -> None:
    from threading import Event

    async def check() -> None:
        slots = BulkReads(1)
        entered, release = asyncio.Event(), Event()
        loop = asyncio.get_running_loop()
        seed = Replica._seed

        def block(replica: Replica[Ticket], signed: bool, expected: int) -> None:
            loop.call_soon_threadsafe(entered.set)
            assert release.wait(5)
            seed(replica, signed, expected)

        async with (
            asyncio.timeout(10),
            host(f"sqlite+aiosqlite:///{tmp_path}/db", asyncio.Event()) as url,
        ):
            client = session(url, tmp_path / "workspace")
            repo = client.subscribe("tickets", Ticket, Selection(team="ci"))
            with (
                patch("projection_kit.workspace.worker.bulk_reads", slots),
                patch.object(Replica, "_seed", block),
            ):
                async with client:
                    await entered.wait()
                    closing = asyncio.create_task(client.close())
                    try:
                        while repo.status != "closed":
                            await repo.wait_for_change()
                        assert not closing.done() and slots.available == 0
                    finally:
                        release.set()
                    await closing
                assert slots.available == 1

    asyncio.run(check())


def test_ingestion_rejects_lossy_documents_before_writing() -> None:
    class Item(BaseModel):
        status: str = Field(default="open", validation_alias="wireStatus")
        amount: int | float = 0

    async def allow(token: str, body: WriteRequest[Item]) -> Writer:
        return Writer(actor="publisher")

    async def check() -> None:
        db = create_async_engine("sqlite+aiosqlite://")
        async with AsyncExitStack() as stack:
            stack.push_async_callback(db.dispose)
            repo = DocumentRepository(Item, db, partition="test", collection="tickets")
            await repo.install()
            engine = Engine(stack.enter_context(closing(Journal(Ticket))))
            app = create_multiplex_app(
                [channel("tickets", engine, Selection, grant)],
                identify=identify,
                signing_key=b"x" * 32,
            )
            add_ingestion(app, repo, allow, identify=identify)
            client = await stack.enter_async_context(
                httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app), base_url="http://test", headers=AUTH
                )
            )
            value = {"wireStatus": "private"}
            body = {
                "request_id": "r",
                "records": [
                    {"key": "a", "value": {"wireStatus": "open"}},
                    {"key": "b", "value": value},
                ],
            }
            response = await client.post(PATH, json=body)
            assert response.status_code == 422
            assert response.json() == {
                "request_id": "r",
                "code": "invalid_request",
                "retryable": False,
            }
            assert await repo.get("a") is None
            value["wireStatus"] = "open"
            for amount in (2**64 + 1, 1e20, "Infinity"):
                rejected = await client.post(
                    PATH,
                    json={
                        "request_id": "r",
                        "records": [{"key": "a", "value": {"amount": amount}}],
                    },
                )
                assert rejected.status_code == 422
                assert rejected.json() == response.json()
                assert await repo.get("a") is None
            written = await client.post(PATH, json=body)
            assert written.json() == {"request_id": "r", "first": 1, "last": 2}
            assert (await client.post(PATH, json=body)).json() == written.json()
            body["records"] = [{"key": "b", "value": None}]
            assert (await client.post(PATH, json=body)).status_code == 409

    asyncio.run(check())


@pytest.mark.parametrize("bad", [None, {}])
def test_workspace_requires_stream_settings(tmp_path: Path, bad: object) -> None:
    from typing import cast

    with pytest.raises(TypeError, match="StreamSettings"):
        ProjectionClient(
            "https://example.org",
            directory=tmp_path,
            identity="a",
            http_factory=httpx.AsyncClient,
            timing=cast(StreamSettings, bad),
        )
