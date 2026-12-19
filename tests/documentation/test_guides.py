"""Exercise Markdown examples with local application fixtures and no external services."""

import ast
import asyncio
import inspect
import json
import logging
import os
import re
import shutil
import subprocess
import sys
from contextlib import ExitStack
from pathlib import Path
from typing import Any

import httpx
import pytest
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine
from starlette.types import ASGIApp

from examples import multiple_sources as demo
from examples.demo import ticket_app, tickets
from examples.tickets import Ticket, edit, main
from projection_kit import Observation, Scope, Settings, open_projection
from projection_kit.ingestion.polling import Poller, SnapshotPoller
from projection_kit.ingestion.registry import ProjectionRegistry
from projection_kit.ingestion.windows import Phase, Progress, WindowPage
from projection_kit.publication.engine import Engine
from projection_kit.replica.sqlite import Replica
from projection_kit.storage.journal import Journal
from projection_kit.transport.api import create_app
from projection_kit.transport.channels import channel
from projection_kit.workspace.subscriptions import WorkspaceIdentity
from tests.support.host import identify
from tests.support.loopback import serve
from tests.support.windows import NOW, Source
from tests.support.workspace import Selection, authorize, grant

pytestmark = pytest.mark.integration
ROOT = Path(__file__).resolve().parents[2]
GUIDES = [ROOT / "README.md", *sorted((ROOT / "docs").rglob("*.md"))]
FENCE = re.compile(r"^```(python|json|sh)\n(.*?)^```", re.M | re.S)


def blocks(path: Path, language: str) -> list[str]:
    return [code for kind, code in FENCE.findall(path.read_text()) if kind == language]


def test_guide_inventory() -> None:
    """New runnable blocks need fixtures, including fragments using host variables."""
    assert {p.stem: len(b) for p in GUIDES if (b := blocks(p, "python"))} == {
        "README": 1,
        "configuration": 2,
        "getting-started": 1,
        "ingestion": 1,
        "models-and-adapters": 7,
        "multiple-sources": 4,
        "observability": 5,
        "operations": 3,
        "reference": 4,
        "record-fingerprints": 1,
        "workspace": 8,
    }
    for path in GUIDES:
        for raw in blocks(path, "json"):
            value = json.loads(raw)
            if path.stem == "operations":
                Settings.model_validate_json(raw)
            elif path.stem == "multiple-sources":
                assert value["live"] is True
            else:
                assert value["event"] == "poll.retry"
    (snippet,) = [s for s in blocks(ROOT / "docs/merkle.md", "sh") if "<<'PY'" in s]
    exec(snippet.split("\n", 1)[1].rsplit("\nPY", 1)[0], {})


def example(name: str, index: int, env: dict[str, Any]) -> None:
    """Execute the original block, allowing fragments inside an async lifespan."""
    path = next(p for p in GUIDES if p.stem == name)
    block = blocks(path, "python")[index]
    offset = path.read_text().split(block, 1)[0].count("\n")
    code = compile("\n" * offset + block, str(path), "exec", flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT)
    result = eval(code, env)
    if inspect.iscoroutine(result):
        asyncio.run(result)


def test_configuration(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    pytest.importorskip("pydantic_settings")
    monkeypatch.setenv("TICKETS__BACKEND__KIND", "sqlite")
    monkeypatch.setenv("TICKETS__CAPACITY", "2048")
    env: dict[str, Any] = {}
    example("configuration", 0, env)
    assert env["app_settings"].tickets.capacity == 2048

    from projection_kit import SQLite

    monkeypatch.chdir(tmp_path)
    yaml = (ROOT / "docs/configuration.md").read_text().split("```yaml", 1)[1].split("```", 1)[0]
    Path("projections.yaml").write_text(yaml)
    env["directory_backend"] = SQLite()
    example("configuration", 1, env)
    assert env["users"].polling.scan_interval == 900


def test_standalone_demo(tmp_path: Path) -> None:
    """Run the copied application without the source tree on the import path."""
    shutil.copyfile(ROOT / "examples/demo.py", tmp_path / "demo.py")
    env = os.environ.copy()
    env.pop("PYTHONPATH", None)
    output = subprocess.check_output(
        [sys.executable, "demo.py"], cwd=tmp_path, env=env, text=True, timeout=45
    )
    expected = (ROOT / "docs/getting-started.md").read_text().split("```text\n")[1].split("```")[0]
    assert output.splitlines() == expected.splitlines()


def test_paginated_ticket_source(capsys: pytest.CaptureFixture[str]) -> None:
    """A later revision outside the window must not hide the current one."""
    env: dict[str, Any] = dict(
        Ticket=Ticket,
        edit=edit,
        Observation=Observation,
        Scope=Scope,
        open_projection=open_projection,
    )
    example("models-and-adapters", 1, env)
    source = env["TicketFeed"]()

    async def run() -> None:
        first = await source.fetch(100, 200, None)
        assert first.observations == (edit("T2", 1, "open"), edit("T1", 1, "open"))
        assert first.next_token
        last = await source.fetch(100, 200, first.next_token)
        assert last.observations == (edit("T3", 2, "closed"),)
        assert last.next_token is None
        following = await source.fetch(200, 226, None)
        assert following.observations == (
            Observation[Ticket](key="T2", revision=2, row=None),
            edit("T1", 2, "closed"),
        )
        assert following.next_token is None
        empty = await source.fetch(226, 300, None)
        assert not empty.observations and empty.next_token is None

    asyncio.run(run())
    asyncio.run(env["main"]())
    assert sorted(capsys.readouterr().out.splitlines()) == ["T0 open", "T1 closed", "T3 closed"]


def test_subscriber_and_reference(tmp_path: Path) -> None:
    """Verify the example endpoints and the actual saved receipt on the next POST."""
    requests: list[dict[str, Any]] = []

    async def capture(request: httpx.Request) -> None:
        requests.append(json.loads(request.content)["subscriptions"][0])

    def make_http() -> httpx.AsyncClient:
        return httpx.AsyncClient(
            headers={"Authorization": "Bearer example"},
            event_hooks={"request": [capture]},
            trust_env=False,
        )

    async def run() -> None:
        env: dict[str, Any] = {"__name__": __name__, "Ticket": Ticket}
        example("getting-started", 0, env)
        env.update(Observation=Observation, BaseModel=BaseModel, edit=edit)
        example("models-and-adapters", 0, env)
        example("models-and-adapters", 2, env)
        identity = WorkspaceIdentity(
            environment="test",
            tenant="acme",
            principal="demo",
            policy_version="1",
            schema_version="ticket-v1",
        )
        with Journal(Ticket) as journal:
            writer = Engine(journal)
            source = env["SourceTicket"](
                id="T1", revision=1, status="open", internal_notes="private"
            )
            change = env["adapter"].adapt(source)
            assert change.row.value.model_dump() == {"status": "open"}
            await writer.commit([change])
            app = ticket_app(writer, b"example", b"x" * 32)
            async with serve(app) as host:
                async with httpx.AsyncClient(base_url=host, trust_env=False) as http:
                    for path, marker in (("/docs", "SwaggerUIBundle"), ("/redoc", "redoc")):
                        page = await http.get(path)
                        assert page.status_code == 200 and marker in page.text
                    schema = (await http.get("/openapi.json")).json()
                    operation = schema["paths"]["/v1/sync"]["post"]
                    assert "HTTP 422" in operation["description"]
                    assert not any(
                        p["name"] == "request" and p["in"] == "query"
                        for p in operation.get("parameters", [])
                    )
                    assert any(
                        "subscriptions" in m.get("properties", {})
                        for m in schema["components"]["schemas"].values()
                    )
                url = host + "/v1/sync"
                async with tickets(url, tmp_path, identity, make_http) as repo:
                    assert await env["ticket_status"](repo, "T1") == "open"
                    assert await env["ticket_status"](repo, "missing") is None
                    response = await env["ticket_response"](repo, "T1")
                    assert response.model_dump() == {"id": "T1", "is_open": True}
                    assert await env["ticket_response"](repo, "missing") is None
                    position = repo.sequence
                await writer.commit([edit("T1", 2, "closed")])
                async with tickets(url, tmp_path, identity, make_http) as reopened:
                    assert await env["ticket_status"](reopened, "T1") == "closed"
                    assert not (await env["ticket_response"](reopened, "T1")).is_open
                assert not requests[0].get("resume")
                assert requests[1]["resume"]["cursor"]["seq"] == position
                assert requests[1]["resume"]["signature"]

    asyncio.run(run())


def test_publishing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    example("README", 0, {})
    scope = Scope(reader="me", topics=frozenset({"payments"}), policy_version="1")
    with Replica(Ticket) as replica:
        env: dict[str, Any] = dict(
            Build=Ticket, scope=scope, replica=replica, observations=[edit("42", 1, "open")]
        )
        monkeypatch.setenv("PROJECTION_CONFIG", blocks(ROOT / "docs/operations.md", "json")[0])
        for i in range(3):
            example("operations", i, env)
        assert replica.get("42") == edit("42", 1, "open").row


def test_ingestion() -> None:
    async def save(db: AsyncConnection, tenant: str) -> None:
        await db.execute(
            env["builds"]
            .insert()
            .values(
                id=1, tenant=tenant, revision=1, body={"status": "ok", "internal_notes": "hidden"}
            )
        )

    env: dict[str, Any] = dict(save_builds_and_scan_position=save)
    example("ingestion", 0, env)

    async def run() -> None:
        db = create_async_engine("sqlite+aiosqlite://")
        try:
            async with db.begin() as conn:
                await conn.run_sync(env["builds"].metadata.create_all)
            async with db.connect() as conn:
                await env["ingest"](
                    conn, Settings.model_validate({"backend": {"kind": "sqlite"}}), "test"
                )
        finally:
            await db.dispose()

    asyncio.run(run())


class Catalog(BaseModel):
    region: str


def test_multiple_sources() -> None:

    async def authorize_channel(token: str, query: Selection | Catalog) -> Scope | None:
        return demo.GRANT if token == "read" else None

    async def verify_channels() -> None:
        (raw,) = blocks(ROOT / "docs/multiple-sources.md", "json")
        body = json.loads(raw)
        body["live"] = False  # Finish after both snapshots.
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=env["app"]), base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/sync", json=body, headers={"Authorization": "Bearer read"}
            )
            response.raise_for_status()
            events = [
                json.loads(line[6:])
                for line in response.text.splitlines()
                if line.startswith("data: ")
            ]
            assert {item["projection"] for item in events} == {"tickets", "taxonomy"}
            assert all("code" not in item for item in events)

    async def ready() -> None:
        async with asyncio.timeout(4):
            await demo.mirror(tickets, env["ticket_replica"])
            await demo.mirror(products, env["catalog_replica"])
            with Replica(demo.Incident) as alerts:
                await demo.mirror(incidents, alerts)

    with ExitStack() as stack:
        tickets = Engine(stack.enter_context(Journal(demo.Ticket)))
        products = Engine(stack.enter_context(Journal(demo.Product)))
        incidents = Engine(stack.enter_context(Journal(demo.Incident)))
        env: dict[str, Any] = dict(
            request_id="r1",
            tickets=tickets,
            products=products,
            incidents=incidents,
            serve=ready,
            ticket_api=demo.Changes("t", demo.Ticket(product_id="p", status="open")),
            catalog_api=demo.Catalog(),
            incident_api=demo.Changes("i", demo.Incident(products=("p",), active=True)),
            ProjectionRegistry=ProjectionRegistry,
            Poller=Poller,
            SnapshotPoller=SnapshotPoller,
            Team=Selection,
            Catalog=Catalog,
            authorize_tickets=authorize_channel,
            authorize_catalog=authorize_channel,
            authorize_incidents=authorize_channel,
            identify=identify,
            signing_key=b"k" * 32,
            ticket_replica=stack.enter_context(Replica(demo.Ticket)),
            catalog_replica=stack.enter_context(Replica(demo.Product)),
            event="error",
            data='{"request_id":"r1","projection":"tickets","code":"unavailable","retryable":true}',
        )
        example("multiple-sources", 0, env)
        example("multiple-sources", 2, env)
        asyncio.run(verify_channels())
        example("multiple-sources", 3, env)
        assert env["error"].code == "unavailable"


def test_typed_sdk_binding() -> None:
    class Search(BaseModel):
        since: int
        until: int
        cursor: str | None

    class Item(BaseModel):
        id: str
        version: int

    class Results(BaseModel):
        items: tuple[Item, ...]
        next_cursor: str | None

    class Client:
        async def find(self, request: Search) -> Results:
            assert request == Search(since=10, until=20, cursor="next")
            return Results(items=(Item(id="a", version=2),), next_cursor=None)

    env: dict[str, Any] = dict(Item=Item, Results=Results, Search=Search, client=Client())
    example("multiple-sources", 1, env)
    page = asyncio.run(env["source"].fetch(10, 20, "next"))
    assert page.observations[0].row.value == Item(id="a", version=2)


def test_reference_and_observability(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OTEL_SDK_DISABLED", "true")
    for name in ("projection_kit", "projection_kit.audit"):
        logger = logging.getLogger(name)
        monkeypatch.setattr(logger, "handlers", [])
        monkeypatch.setattr(logger, "level", logger.level)
        monkeypatch.setattr(logger, "propagate", logger.propagate)
    adapter = Source()
    adapter.pages.append(WindowPage(["first"]))
    with Journal(Ticket) as journal:
        env: dict[str, Any] = dict(
            main=main,
            meters=None,
            traces=None,
            create_app=create_app,
            identify=identify,
            engine=Engine(journal),
            authorize=grant,
            key=b"x" * 32,
            channel=channel,
            Subscription=Selection,
            saved_progress=Progress(phase=Phase.BACKFILL, watermark=NOW),
            adapter=adapter,
        )
        for i in range(4):
            example("reference", i, env)
        assert adapter.saved
        for i in range(5):
            example("observability", i, env)


def test_workspace(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("HOME", str(tmp_path))
    db = create_async_engine("sqlite+aiosqlite://")

    async def host(app: ASGIApp) -> None:
        await env["documents"].upsert("42", env["Build"](status="failed", internal_notes="hidden"))
        await env["feed"].drain()
        env["watermark"] = env["engine"].watermark
        async with serve(app) as url, asyncio.timeout(6):
            monkeypatch.setenv("PROJECTION_SYNC_URL", url + "/v1/sync")
            await env["show_failures"]()

    def auth(request: httpx.Request) -> httpx.Request:
        request.headers["Authorization"] = "Bearer read"
        return request

    env: dict[str, Any] = dict(
        serve=host,
        application_auth=auth,
        db=db,
        settings=Settings.model_validate({"backend": {"kind": "sqlite"}}),
        authorize_read=grant,
        authorize_write=authorize,
        identify=identify,
        signing_key=b"s" * 32,
    )
    try:
        # The final retention example needs checkpoints from the running host.
        retention = len(blocks(ROOT / "docs/workspace.md", "python")) - 1
        for i in range(retention):
            example("workspace", i, env)
        assert env["ranked"].filter.field == "custom.rank"
        from projection_kit.contracts.catalog import Catalog
        from projection_kit.query.sqlite import configure_indexes, explain

        with Replica(env["BuildSummary"]) as local:
            catalog = Catalog.from_model(env["BuildSummary"], include={"active", "custom.score"})
            configure_indexes(local, catalog, (env["score_index"],))
            assert any("pk_field_" in step for step in explain(local, catalog, env["leaderboard"]))
        assert "42 failed" in capsys.readouterr().out
        with Journal(Ticket) as history:
            env.update(badges_checkpoint=env["watermark"], history_checkpoint=history.watermark)
            example("workspace", retention, env)
            assert env["result"].tombstones == env["result"].receipts == 0
    finally:
        asyncio.run(db.dispose())


def test_component_map_tracks_package_and_test_owners() -> None:
    reference = (ROOT / "docs/reference.md").read_text()
    table = reference.split("### Find the implementation")[1].split("\n## ")[0]
    owners = {p.parent.name for p in (ROOT / "src/projection_kit").glob("*/__init__.py")}
    assert set(re.findall(r"\(\.\./src/projection_kit/(\w+)/\)", table)) == owners
    for name in owners:
        assert f"(../tests/{name}/)" in table
        assert any((ROOT / "tests" / name).glob("test_*.py")), name


def test_local_guide_links() -> None:
    for path in [
        *GUIDES,
        ROOT / "AGENTS.md",
        ROOT / "CONTRIBUTING.md",
        ROOT / "llms.txt",
        ROOT / ".github/pull_request_template.md",
    ]:
        prose = re.sub(r"^```.*?^```", "", path.read_text(), flags=re.M | re.S)
        prose = re.sub(r"`[^`\n]*`", "", prose)
        for link in re.findall(r"\[[^\]\n]+\]\(([^)\s]+)\)", prose):
            target, _, anchor = link.partition("#")
            if ":" in target:
                continue
            page = path.parent / target if target else path
            assert page.exists(), (path.name, link)
            if anchor and page.suffix == ".md":
                headings = re.findall(r"^#+ (.+)$", page.read_text(), re.M)
                anchors = {
                    re.sub(r"[^\w -]", "", title.lower()).replace(" ", "-") for title in headings
                }
                assert anchor in anchors, (path.name, link)


def test_set_checkpoint_survives_hash_seed_change(tmp_path: Path) -> None:
    """Reopen the same durable manifest in a second installed-package process."""
    (model,) = blocks(ROOT / "docs/record-fingerprints.md", "python")
    script = (
        model
        + """
import asyncio
from projection_kit import Observation, Row, Scope
from projection_kit.publication.engine import Engine
from projection_kit.storage.journal import Journal

async def check():
    scope = Scope(reader="test", policy_version="1", topics=frozenset({"ops"}))
    task = Task(labels=frozenset("abcdefgh"), steps=["z", "a"])
    assert task.model_dump(mode="json") == {"labels": list("abcdefgh"), "steps": ["z", "a"]}
    with Journal(Task, "tasks.db") as journal:
        owner = Engine(journal)
        if not owner.head:
            row = Row[Task](key="a", topics=scope.topics, value=task)
            await owner.commit([Observation[Task](key="a", revision=1, row=row)])
        point = await owner.checkpoint(scope)
        frame = await owner.collect(scope)
        assert point and frame.upserts[0].value == task
        assert await point.verify(rows=frame.upserts, through=frame.through)
        print(point.root)

asyncio.run(check())
"""
    )
    roots = [
        subprocess.check_output(
            [sys.executable, "-c", script],
            cwd=tmp_path,
            env={**os.environ, "PYTHONHASHSEED": seed},
            timeout=20,
        )
        for seed in ("1", "2")
    ]
    assert roots[0] == roots[1]


@pytest.mark.database
def test_postgresql_mirror_guide() -> None:
    from sqlalchemy import Boolean, Column, select

    from tests.support.reporting import reporting

    env: dict[str, Any] = {"__name__": __name__, "Ticket": Ticket, "BaseModel": BaseModel}
    example("models-and-adapters", 3, env)

    async def run() -> None:
        async with reporting(Column("is_open", Boolean, nullable=False)) as (db, table):
            with Journal(Ticket) as journal:
                writer = Engine(journal)
                await writer.commit([edit("T1", 1, "open"), edit("T2", 1, "closed")])
                scope = Scope(reader="report", topics=frozenset({"payments"}), policy_version="1")
                await env["mirror"](db, table, writer, scope)
                async with db.connect() as conn:
                    assert dict((await conn.execute(select(table))).tuples().all()) == {
                        "T1": True,
                        "T2": False,
                    }

    asyncio.run(run())


@pytest.mark.database
def test_ticket_bridge() -> None:
    """Exercise the guide against a real mirror and a deliberately slow recipient."""
    from sqlalchemy import Boolean, Column, text

    from projection_kit.destinations.delivery import deliver
    from projection_kit.emissions.events import Emission
    from projection_kit.emissions.outbox import Outbox
    from tests.support.reporting import reporting

    env: dict[str, Any] = {"__name__": __name__, "Ticket": Ticket, "BaseModel": BaseModel}
    example("models-and-adapters", 3, env)
    example("models-and-adapters", 4, env)

    async def run() -> None:
        async with reporting(Column("is_open", Boolean, nullable=False)) as (db, table):
            with Journal(Ticket) as journal:
                writer = Engine(journal)
                scope = Scope(reader="bridge", topics=frozenset({"payments"}), policy_version="1")
                sender = create_async_engine(
                    db.url, connect_args={"options": f"-csearch_path={table.schema}"}
                )
                outbox = Outbox(sender, table, env["Report"], destination="ticket")
                sent: list[dict[str, Any]] = []

                async def record(update: Emission[Any]) -> None:
                    sent.append(update.model_dump())

                async def fail(update: Emission[Any]) -> None:
                    await record(update)
                    raise TimeoutError

                async def sync() -> None:
                    await env["mirror"](db, table, writer, scope)

                async def change_in_flight(update: Emission[Any]) -> None:
                    await record(update)
                    await writer.commit([edit("T1", 2, "closed")])
                    await sync()

                try:
                    async with sender.begin() as conn:
                        await outbox.install(conn)
                        await conn.exec_driver_sql("""
                            INSERT INTO ticket_outbox (id, changes)
                            VALUES ('closed', '{"is_open": false}'), ('gone', NULL)
                        """)
                    await env["ticket_destination"](sender, table, record).install()
                    assert await outbox.send_one(record)
                    assert await outbox.send_one(record)
                    assert sent == [
                        {
                            "delivery_id": 1,
                            "record_id": "closed",
                            "schema_version": 1,
                            "projection": "tickets",
                            "event_type": "record.updated",
                            "changes": {"is_open": False},
                        },
                        {
                            "delivery_id": 2,
                            "record_id": "gone",
                            "schema_version": 1,
                            "projection": "tickets",
                            "event_type": "record.removed",
                            "changes": None,
                        },
                    ]
                    sent.clear()
                    await writer.commit([edit("T1", 1, "open"), edit("T2", 1, "open", "other")])
                    await sync()
                    # Delay only T1, then reconnect. A healthy T2 must pass it.
                    await writer.commit([edit("T2", 2, "open")])
                    await sync()
                    assert await outbox.send_one(fail)
                    await sender.dispose()
                    async with sender.begin() as conn:
                        await outbox.install(conn)  # Reinstallation preserves pending deliveries.
                    assert await outbox.send_one(record)
                    assert [event["record_id"] for event in sent] == ["T1", "T2"]
                    async with sender.begin() as conn:
                        assert (
                            await conn.scalar(
                                text("SELECT retry_seconds FROM ticket_outbox WHERE id='T1'")
                            )
                            == 2
                        )
                        await conn.execute(
                            text("UPDATE ticket_outbox SET available_at=now() WHERE id='T1'")
                        )

                    async def permanent(update: Emission[Any]) -> None:
                        raise ValueError("invalid destination")

                    with pytest.raises(ValueError, match="invalid destination"):
                        await outbox.send_one(permanent)
                    assert await outbox.send_one(change_in_flight)
                    assert (
                        sent[0]
                        == sent[2]
                        == {
                            "delivery_id": sent[0]["delivery_id"],
                            "record_id": "T1",
                            "schema_version": 1,
                            "projection": "tickets",
                            "event_type": "record.updated",
                            "changes": {"is_open": True},
                        }
                    )
                    assert await outbox.send_one(record)
                    assert sent[-1]["changes"] == {"is_open": False}
                    assert sent[-1]["delivery_id"] > sent[0]["delivery_id"]
                    await writer.commit([edit("T1", 3, "pending")])
                    await sync()
                    assert not await outbox.send_one(record)

                    # A late failure must not delay a newer removal.
                    await writer.commit([edit("T1", 4, "open")])
                    await sync()

                    async def replaced_during_failure(update: Emission[Any]) -> None:
                        await record(update)
                        await writer.commit([edit("T1", 5, "open", "other")])
                        await sync()
                        raise ConnectionError

                    assert await outbox.send_one(replaced_during_failure)
                    assert await outbox.send_one(record)
                    assert sent[-1]["record_id"] == "T1" and sent[-1]["changes"] is None
                    assert sent[-1]["delivery_id"] > sent[-2]["delivery_id"]
                    assert not await outbox.send_one(record)

                    await writer.commit([edit("T1", 6, "open")])
                    await sync()
                    # Visibility changed offline while an open update was still queued.
                    await writer.commit([edit("T1", 7, "open", "other")])
                    events: asyncio.Queue[Emission[Any]] = asyncio.Queue()

                    async def block_on_open(update: Emission[Any]) -> None:
                        await record(update)
                        events.put_nowait(update)
                        if update.changes and update.changes.is_open:
                            await asyncio.Future[None]()

                    worker = asyncio.create_task(
                        deliver(
                            writer,
                            scope,
                            env["ticket_destination"](sender, table, block_on_open),
                            live=True,
                        )
                    )
                    try:
                        async with asyncio.timeout(10):
                            assert (await events.get()).changes is None
                            await writer.commit([edit("T1", 8, "open")])
                            opened = (await events.get()).changes
                            assert opened and opened.is_open is True
                    finally:
                        worker.cancel()
                        with pytest.raises(asyncio.CancelledError):
                            await worker
                    assert await outbox.send_one(record)
                    assert sent[-1] == sent[-2]
                    await writer.commit([Observation[Ticket](key="T1", revision=9, row=None)])
                    await sync()
                    assert await outbox.send_one(record)
                    assert sent[-1]["changes"] is None

                    # Separate commits before the next send collapse to the latest flag.
                    for revision, status in enumerate(("open", "closed", "open"), start=10):
                        await writer.commit([edit("T1", revision, status)])
                        await sync()
                    assert await outbox.send_one(record)
                    assert sent[-1]["changes"] == {"is_open": True}
                    assert not await outbox.send_one(record)

                    async def cancelled(update: Emission[Any]) -> None:
                        raise asyncio.CancelledError

                    await writer.commit([edit("T1", 13, "closed")])
                    async with asyncio.timeout(5):
                        with pytest.raises(ExceptionGroup) as stopped:
                            await deliver(
                                writer,
                                scope,
                                env["ticket_destination"](sender, table, cancelled),
                                live=True,
                            )
                    assert len(stopped.value.exceptions) == 1
                    assert (
                        str(stopped.value.exceptions[0]) == "emission worker stopped unexpectedly"
                    )
                    assert await outbox.send_one(record)
                    assert sent[-1]["changes"] == {"is_open": False}
                finally:
                    await sender.dispose()

    asyncio.run(run())


@pytest.mark.database
def test_coalesced_emissions() -> None:
    """Exercise partial changes, explicit clears, retries and removals on one real outbox."""
    from sqlalchemy import Column, Text, text

    from projection_kit.emissions.events import Emission
    from projection_kit.emissions.outbox import Outbox
    from tests.support.reporting import reporting

    env: dict[str, Any] = {"__name__": __name__, "BaseModel": BaseModel}
    example("models-and-adapters", 5, env)
    changes = env["Changes"]

    async def run() -> None:
        async with reporting(
            Column("status", Text), Column("assignee", Text), Column("private", Text)
        ) as (db, table):
            sender = create_async_engine(
                db.url, connect_args={"options": f"-csearch_path={table.schema}"}
            )
            outbox = Outbox(sender, table, changes, destination="support")
            events: list[Emission[Any]] = []

            async def record(event: Emission[Any]) -> None:
                events.append(event)

            async def write(statement: str) -> None:
                async with sender.begin() as conn:
                    await conn.execute(text(statement))

            try:
                async with sender.begin() as conn:
                    await outbox.install(conn)
                await write("INSERT INTO tickets VALUES ('T1','open','Ada','hidden')")
                assert await outbox.send_one(record)
                assert json.loads(events[-1].model_dump_json())["changes"] == {
                    "status": "open",
                    "assignee": "Ada",
                }
                async with sender.connect() as conn:
                    await conn.execute(text("UPDATE tickets SET assignee='rolled back'"))
                    await conn.rollback()
                await write("UPDATE tickets SET private='ignored'")
                assert not await outbox.send_one(record)
                await write("UPDATE tickets SET status='pending'")
                await write("UPDATE tickets SET assignee='Grace'")
                await write("UPDATE tickets SET status='closed'")
                assert await outbox.send_one(record)
                assert events[-1].changes == changes(status="closed", assignee="Grace")
                assert not await outbox.send_one(record)
                await write("UPDATE tickets SET assignee=NULL")

                async def timeout(event: Emission[Any]) -> None:
                    await record(event)
                    await write("UPDATE tickets SET status='open'")
                    raise TimeoutError

                assert await outbox.send_one(timeout)
                assert json.loads(events[-1].model_dump_json())["changes"] == {"assignee": None}
                assert await outbox.send_one(record)
                assert json.loads(events[-1].model_dump_json())["changes"] == {
                    "assignee": None,
                    "status": "open",
                }
                assert events[-1].delivery_id > events[-2].delivery_id
                await write("UPDATE tickets SET assignee='removed'")
                await write("DELETE FROM tickets")
                assert await outbox.send_one(record)
                assert events[-1].changes is None
                assert not await outbox.send_one(record)

                # Reinsertion before a removal is sent must replace the old patch.
                await write("INSERT INTO tickets VALUES ('T1','open','stale','private')")
                await write("DELETE FROM tickets")
                await write("INSERT INTO tickets VALUES ('T1','pending',NULL,'private')")

                class Narrow(BaseModel):
                    status: str

                with pytest.raises(ValueError, match="contract"):
                    await Outbox(sender, table, Narrow, destination="support").send_one(record)
                assert await outbox.send_one(record)
                assert json.loads(events[-1].model_dump_json())["changes"] == {
                    "status": "pending",
                    "assignee": None,
                }
                assert not await outbox.send_one(record)
            finally:
                await sender.dispose()

    asyncio.run(run())


@pytest.mark.database
def test_outbound_destination_isolation() -> None:
    """Different selections share one source without reading unrelated JSON or sharing a queue."""
    from pydantic import Field
    from sqlalchemy import JSON, Column, MetaData, Table, Text, text
    from sqlalchemy.exc import ProgrammingError

    from projection_kit.emissions.outbox import Outbox
    from tests.support.reporting import reporting

    class State(BaseModel):
        state: str

    class Owner(BaseModel):
        owner: str | None = None

    class Swapped(BaseModel):
        state: str | None = Field(None, alias="owner")
        owner: str | None = Field(None, alias="state")

    class Private(BaseModel):
        owner: str = Field(exclude=True)

    class Conditional(BaseModel):
        owner: str = Field(exclude_if=lambda owner: owner == "private")

    async def run() -> None:
        async with reporting(Column("unused", Text)) as (db, fixture):
            table = Table(
                "inventory",
                MetaData(schema=fixture.schema),
                Column("sku", Text, primary_key=True),
                Column("state", Text),
                Column("owner", Text),
                Column("details", JSON),
            )
            state = Outbox(db, table, State, destination="catalog")
            owner = Outbox(db, table, Owner, destination="assignments")
            with pytest.raises(ValueError, match="validation alias"):
                Outbox(db, table, Swapped, destination="swapped")
            with pytest.raises(ValueError, match="excluded"):
                Outbox(db, table, Private, destination="private")
            with pytest.raises(ValueError, match="excluded"):
                Outbox(db, table, Conditional, destination="conditional")
            async with db.begin() as conn:
                await conn.run_sync(table.create)
                await state.install(conn)
                await owner.install(conn)
            conflict = Outbox(db, table, Owner, destination="catalog")
            with pytest.raises(ValueError, match="contract"):
                async with db.begin() as conn:
                    await conflict.install(conn)

            received: list[dict[str, Any]] = []

            async def receive(event: Any) -> None:
                received.append(event.model_dump())

            async with db.begin() as conn:
                # PostgreSQL JSON can store this escape, JSONB cannot.
                await conn.execute(
                    table.insert().values(sku="X", state="new", owner="Ada", details="\x00")
                )
            with pytest.raises(ValueError, match="contract"):
                await conflict.send_one(receive)
            assert await state.send_one(receive)
            assert await owner.send_one(receive)
            assert [(e["record_id"], e["changes"]) for e in received] == [
                ("X", {"state": "new"}),
                ("X", {"owner": "Ada"}),
            ]
            async with db.begin() as conn:
                await conn.execute(table.update().values(owner=None))
            assert not await state.send_one(receive)
            assert await owner.send_one(receive)
            assert received[-1]["changes"] == {"owner": None}
            async with db.begin() as conn:
                await conn.execute(
                    text(f"ALTER TABLE {table.fullname} RENAME COLUMN owner TO renamed")
                )
            with pytest.raises(ProgrammingError, match="owner"):
                async with db.begin() as conn:
                    await conn.execute(text(f"UPDATE {table.fullname} SET renamed='another'"))
            assert not await owner.send_one(receive)
            assert not await state.send_one(receive)

    asyncio.run(run())


def test_direct_emission_guide() -> None:
    """Use the documented callback with a real scope and no PostgreSQL connection."""
    received: list[dict[str, Any]] = []

    class Receiver:
        async def publish(self, event: dict[str, Any]) -> None:
            received.append(event)

    with Journal(Ticket) as journal:
        writer = Engine(journal, capacity=4)
        asyncio.run(writer.commit([edit("A", 1, "closed")]))
        scope = Scope(reader="direct", topics=frozenset({"payments"}), policy_version="1")
        example(
            "models-and-adapters", 6, {"writer": writer, "scope": scope, "receiver": Receiver()}
        )
    assert received == [
        {
            "schema_version": 1,
            "event_type": "record.updated",
            "projection": "tickets",
            "record_id": "A",
            "delivery_id": 1,
            "changes": {"status": "closed"},
        }
    ]


@pytest.mark.database
def test_outbound_json_number_types() -> None:
    """Keep numeric type changes visible even when JSONB compares the values as equal."""
    from sqlalchemy import Column
    from sqlalchemy.dialects.postgresql import JSONB

    from projection_kit.emissions.events import Emission
    from projection_kit.emissions.outbox import Outbox
    from tests.support.reporting import reporting

    class Scores(BaseModel):
        data: dict[str, int | float]

    async def run() -> None:
        async with reporting(Column("data", JSONB)) as (db, table):
            outbox = Outbox(db, table, Scores, destination="scores")
            values: list[int | float] = []

            async def receive(event: Emission[Scores]) -> None:
                values.append(json.loads(event.model_dump_json())["changes"]["data"]["score"])

            async with db.begin() as conn:
                await outbox.install(conn)
                await conn.execute(table.insert().values(id="T1", data={"score": 1}))
            assert await outbox.send_one(receive)
            for score in (1.0, 1):
                async with db.begin() as conn:
                    await conn.execute(table.update().values(data={"score": score}))
                assert await outbox.send_one(receive)
            assert [type(value) for value in values] == [int, float, int]
            async with db.begin() as conn:
                await conn.execute(table.update().values(data={"score": 1}))
            assert not await outbox.send_one(receive)

    asyncio.run(run())
