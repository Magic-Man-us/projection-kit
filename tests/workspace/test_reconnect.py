"""Inject deterministic transport breaks while preserving the real typed SSE protocol."""

import asyncio
import json
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Self
from unittest.mock import patch

import httpx
import pytest
from pydantic import BaseModel, model_validator

from examples.tickets import Ticket, edit
from projection_kit import ProjectionError
from projection_kit.contracts.catalog import LocalIndex
from projection_kit.contracts.models import Chunk, Contract, Cursor, Frame, Resume
from projection_kit.contracts.wire import ProjectedResponse
from projection_kit.observability.signals import Telemetry, telemetry
from projection_kit.query.models import Predicate, View
from projection_kit.query.sqlite import apply_indexes
from projection_kit.replica.group import ReplicaGroup
from projection_kit.replica.sqlite import Replica
from projection_kit.workspace.client import ProjectionClient

pytestmark = pytest.mark.integration


class Stream(httpx.AsyncByteStream):
    def __init__(self, rid: str, attempt: int, disconnect: asyncio.Event, *, changed: bool = False):
        self.rid = rid
        self.attempt = attempt
        self.disconnect = disconnect
        self.changed = changed

    def frame(
        self, seq: int, status: str, *, chunk: Chunk | None = None, start: int | None = None
    ) -> bytes:
        through = Cursor(binding="a", seq=seq)
        row = edit("k", seq, status).row
        assert row
        message = ProjectedResponse[Ticket](
            request_id=self.rid,
            projection="tickets",
            data=Frame(start=start, through=through, upserts=(row,), chunk=chunk),
            resume=None if chunk else Resume(cursor=through, signature="f" * 64),
        )
        return f"event: projection\ndata: {message.model_dump_json()}\n\n".encode()

    async def __aiter__(self) -> AsyncIterator[bytes]:
        catalog = b'event: catalog\ndata: {"tickets":{"fields":[{"key":"status","label":"Status","kind":"string","operators":["eq"]}]}}\n\n'
        yield catalog.replace(b"Status", b"State") if self.changed else catalog
        if self.attempt == 1:
            yield self.frame(1, "old")
            await self.disconnect.wait()
            yield self.frame(2, "partial", chunk=Chunk(snapshot="x", index=0, final=False))
            raise httpx.ReadError("socket interrupted")
        if self.attempt == 2:
            yield self.frame(3, "replayed", start=1)
        else:
            yield self.frame(4, "fresh")
        await asyncio.Event().wait()


def test_reject_non_idempotent_query(tmp_path: Path) -> None:
    class Query(BaseModel):
        team: str

        @model_validator(mode="after")
        def normalize(self) -> Self:
            self.team = "team/" + self.team
            return self

    query = Query(team="red")
    client = ProjectionClient(
        "https://example.org/sync",
        directory=tmp_path,
        identity="test",
        http_factory=httpx.AsyncClient,
    )
    with pytest.raises(ValueError, match="round-trip"):
        client.subscribe("tickets", Ticket, query)
    assert query.team == "team/red"


@pytest.mark.parametrize("changed", [False, True])
def test_reconnect_offline_reads_and_invalid_cursor(tmp_path: Path, changed: bool) -> None:
    async def check() -> None:
        disconnect = asyncio.Event()

        class Query(BaseModel):
            team: str

            @model_validator(mode="after")
            def normalize(self) -> Self:
                self.team = "team/" + self.team.removeprefix("team/")
                return self

        query = Query(team="red")
        requests: list[int | None] = []
        bodies: list[object] = []
        token_calls = 0

        async def on_request(request: httpx.Request) -> None:
            nonlocal token_calls
            token_calls += 1

        async def dispatch(request: httpx.Request) -> httpx.Response:
            body = json.loads(request.content)
            (sub,) = body["subscriptions"]
            bodies.append(sub["data"])
            receipt = sub["resume"]
            requests.append(receipt["cursor"]["seq"] if receipt else None)
            rid = body["request_id"]
            if len(requests) == 3:
                return httpx.Response(
                    409, json={"request_id": rid, "code": "invalid_cursor", "projection": "tickets"}
                )
            return httpx.Response(
                200,
                headers={"Content-Type": "text/event-stream"},
                stream=Stream(
                    rid, len(requests), disconnect, changed=changed and len(requests) == 2
                ),
            )

        def session() -> ProjectionClient:
            return ProjectionClient(
                "https://test/v1/sync",
                identity="test",
                directory=tmp_path,
                http_factory=lambda: httpx.AsyncClient(
                    transport=httpx.MockTransport(dispatch), event_hooks={"request": [on_request]}
                ),
            )

        async with asyncio.timeout(6):
            client = session()
            local = client.subscribe(
                "tickets",
                Ticket,
                query,
                indexes=(LocalIndex(fields=("status",), direction="desc"),),
            )
            query.team = "changed"
            with (
                patch("projection_kit.workspace.client.ReplicaGroup", wraps=ReplicaGroup) as groups,
                patch(
                    "projection_kit.workspace.client.apply_indexes", wraps=apply_indexes
                ) as reconciles,
            ):
                async with client:
                    await client.wait_until_ready()
                    plan = await local.explain(View(sort="status", direction="desc"))
                    assert any("pk_field_" in step for step in plan)
                    assert len(await local.read()) == 1
                    assert await local.get("missing") is None
                    disconnect.set()
                    while local.status != "offline":
                        await local.wait_for_change()
                    page = await local.read(
                        View(filter=Predicate(field="status", op="eq", value="old"))
                    )
                    assert len(page) == 1 and requests == [None]
                    await client.wait_until_ready()
                    assert (
                        local.sequence == 3 and (await local.read())[0].value.status == "replayed"
                    )
                    assert local.catalog is not None
                    assert local.catalog.fields[0].label == ("State" if changed else "Status")
            assert groups.call_count == 1
            assert reconciles.call_count == (2 if changed else 1)
            client = session()
            local = client.subscribe("tickets", Ticket, Query(team="red"))
            async with client:
                await client.wait_until_ready()
                assert local.sequence == 4 and (await local.read())[0].value.status == "fresh"
            assert requests == [None, 1, 3, None] and token_calls == 4
            assert bodies == [{"team": "team/red"}] * 4

    asyncio.run(check())


@pytest.mark.parametrize(
    "status, interrupted", [(401, False), (403, False), (422, False), (403, True)]
)
def test_terminal_errors_do_not_loop(tmp_path: Path, status: int, interrupted: bool) -> None:
    class Interrupted(httpx.AsyncByteStream):
        async def __aiter__(self) -> AsyncIterator[bytes]:
            yield b"{"
            raise httpx.ReadError("lost denial body")

    async def check() -> None:

        calls = 0

        async def dispatch(request: httpx.Request) -> httpx.Response:
            nonlocal calls
            calls += 1
            assert telemetry() is signals
            return httpx.Response(status, stream=Interrupted() if interrupted else None)

        client = ProjectionClient(
            "https://test/v1/sync",
            identity="test",
            directory=tmp_path,
            http_factory=lambda: httpx.AsyncClient(transport=httpx.MockTransport(dispatch)),
        )
        local = client.subscribe("tickets", Ticket, Contract())
        signals = Telemetry()
        cleared: list[Telemetry] = []
        original = Replica.clear

        def clear(replica: Replica[Ticket]) -> None:
            cleared.append(telemetry())
            original(replica)

        with signals.activate(), patch.object(Replica, "clear", clear):
            async with asyncio.timeout(3), client:
                with pytest.raises(ProjectionError):
                    await client.wait_until_ready()
                with pytest.raises(RuntimeError):
                    await local.read()
                assert local.status == ("failed" if status == 422 else "denied")
                assert calls == 1
        assert cleared == ([] if status == 422 else [signals])

    asyncio.run(check())


@pytest.mark.parametrize("status, hook", [(401, True), (403, True), (403, False)])
def test_denial_survives_immediate_close(tmp_path: Path, status: int, hook: bool) -> None:
    async def check() -> None:
        disconnect = asyncio.Event()
        calls = 0

        async def raise_errors(response: httpx.Response) -> None:
            response.raise_for_status()

        async def dispatch(request: httpx.Request) -> httpx.Response:
            nonlocal calls
            calls += 1
            if calls == 1:
                return httpx.Response(
                    200,
                    headers={"Content-Type": "text/event-stream"},
                    stream=Stream(json.loads(request.content)["request_id"], 1, disconnect),
                )
            return httpx.Response(status, stream=httpx.ByteStream(b"denied"))

        client = ProjectionClient(
            "https://test/v1/sync",
            identity="test",
            directory=tmp_path,
            http_factory=lambda: httpx.AsyncClient(
                transport=httpx.MockTransport(dispatch),
                event_hooks={"response": [raise_errors] if hook else []},
            ),
        )
        local = client.subscribe("tickets", Ticket, Contract())
        async with asyncio.timeout(5), client:
            await client.wait_until_ready()
            assert await local.get("k")
            disconnect.set()
            while local.status in ("ready", "offline"):
                await local.wait_for_change()
            assert local.status == "denied"
        assert calls == 2

    asyncio.run(check())
    (path,) = tmp_path.glob("*.sqlite3")
    with Replica(Ticket, path) as replica:
        assert replica.get("k") is None
        assert replica.resume is None


@pytest.mark.parametrize("raise_in_hook", [False, True])
def test_untyped_identity_explains_sync_validation(tmp_path: Path, raise_in_hook: bool) -> None:
    """An omitted FastAPI Request annotation becomes a required query parameter."""
    from projection_kit import Scope, open_projection
    from projection_kit.transport.api import create_multiplex_app
    from projection_kit.transport.channels import channel

    async def identify(request):  # type: ignore[no-untyped-def]
        return "reader"

    async def authorize(reader: str, query: Contract) -> Scope | None:
        raise AssertionError("validation must precede authorization")

    async def check_status(response: httpx.Response) -> None:
        if raise_in_hook:
            response.raise_for_status()

    async def check() -> None:
        async with open_projection(Ticket) as writer:
            app = create_multiplex_app(
                [channel("tickets", writer, Contract, authorize)],
                identify=identify,
                signing_key=b"k" * 32,
            )
            operation = app.openapi()["paths"]["/v1/sync"]["post"]
            assert any(
                p["name"] == "request" and p["in"] == "query" and p["required"]
                for p in operation["parameters"]
            )
            client = ProjectionClient(
                "https://private.example/v1/sync",
                directory=tmp_path,
                identity="private-reader",
                http_factory=lambda: httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app), event_hooks={"response": [check_status]}
                ),
            )
            client.subscribe("tickets", Ticket, Contract())
            async with client:
                with pytest.raises(ProjectionError, match="HTTP 422") as failure:
                    await client.wait_until_ready(3)
                assert "request: Request" in str(failure.value)
                assert "private" not in str(failure.value)
                assert isinstance(failure.value.__cause__, httpx.HTTPStatusError)

    asyncio.run(check())
