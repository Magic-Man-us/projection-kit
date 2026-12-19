"""Bounded recovery under active writes and paced loopback SSE delivery."""

import asyncio
import json
from contextlib import closing
from pathlib import Path

import httpx
import pytest
from starlette.types import ASGIApp, Message, Receive, Send
from starlette.types import Scope as ASGIScope

from examples.tickets import Ticket, edit
from projection_kit import Observation, Scope
from projection_kit.configuration.timing import StreamSettings
from projection_kit.contracts.models import Contract, Cursor
from projection_kit.publication.engine import Engine
from projection_kit.recovery.index import IndexCache
from projection_kit.replica.sqlite import Replica
from projection_kit.storage.journal import Journal
from projection_kit.transport.api import create_multiplex_app
from projection_kit.transport.channels import channel
from projection_kit.workspace.client import ProjectionClient
from tests.support.host import identify
from tests.support.loopback import serve

pytestmark = pytest.mark.integration
GRANT = Scope(reader="one", topics=frozenset({"payments"}), policy_version="1")


async def authorize(token: str, query: Contract) -> Scope:
    return GRANT


class Paced:
    """Fragment SSE writes, ending the first offer halfway through."""

    def __init__(self, app: ASGIApp, rate: int) -> None:
        self.app = app
        self.rate = rate
        self.replaced = False
        self.offers = 0
        self.patches = 0
        self.started = asyncio.Event()
        self.reconnected = asyncio.Event()
        self.changed = asyncio.Event()

    async def __call__(self, scope: ASGIScope, receive: Receive, send: Send) -> None:
        closed = False

        async def paced(message: Message) -> None:
            nonlocal closed
            if closed:
                return
            body: bytes = message.get("body", b"")
            if not body.startswith(b"event:"):
                await send(message)
                return
            assert b"private" not in body
            if body.startswith(b"event: repair_offer"):
                self.offers += 1
                if self.offers == 1:
                    self.started.set()
                    closed = True
                    await send({**message, "body": body[: len(body) // 2], "more_body": False})
                    return
                self.reconnected.set()
                await self.changed.wait()
            if self.offers and body.startswith(b"event: projection"):
                frame = json.loads(body.splitlines()[1].removeprefix(b"data: "))["data"]
                self.replaced |= frame["start"] is None
            if body.startswith(b"event: repair_patch"):
                self.patches += 1
            for offset in range(0, len(body), 512):
                fragment = body[offset : offset + 512]
                await asyncio.sleep(len(fragment) / self.rate)
                await send({**message, "body": fragment})

        await self.app(scope, receive, paced)


@pytest.mark.parametrize("retention", [2, 128], ids=["snapshot", "journal"])
@pytest.mark.parametrize(
    ("rate", "writes"),
    [(32768, 80), pytest.param(8192, 600, marks=pytest.mark.benchmark)],
)
def test_writes_during_slow_recovery(
    tmp_path: Path, retention: int, rate: int, writes: int
) -> None:
    async def check() -> Cursor:
        with closing(Journal(Ticket, retention=retention)) as db:
            engine = Engine(db, capacity=2, chunk_size=16)
            engine.apply(edit(str(i), 1, "open" * 40) for i in range(80))
            app = create_multiplex_app(
                [channel("tickets", engine, Contract, authorize)],
                identify=identify,
                signing_key=b"k" * 32,
                timing=StreamSettings(heartbeat=0.1),
            )
            link = Paced(app, rate)
            async with asyncio.timeout(35), serve(link) as url:

                def client() -> ProjectionClient:
                    return ProjectionClient(
                        url + "/v1/sync",
                        identity="test",
                        directory=tmp_path,
                        http_factory=lambda: httpx.AsyncClient(
                            headers={"Authorization": "Bearer test"}, trust_env=False
                        ),
                    )

                first = client()
                mirror = first.subscribe("tickets", Ticket, Contract())
                async with first:
                    await first.wait_until_ready()
                    assert mirror.sequence == 80
                for revision in range(2, 132):
                    engine.apply([edit("0", revision, str(revision))])
                engine._repairs = IndexCache()
                restarted = client()
                local = restarted.subscribe("tickets", Ticket, Contract())
                async with restarted:
                    await link.started.wait()
                    for revision in range(132, 132 + writes):
                        engine.apply([edit("0", revision, f"active-{revision}")])
                        if revision == 155:
                            await link.reconnected.wait()
                        if revision == 165:
                            engine.apply(
                                [
                                    edit("1", 2, "private", "hidden"),
                                    Observation[Ticket](key="2", revision=2, row=None),
                                ]
                            )
                            link.changed.set()
                        await asyncio.sleep(0.01)
                    while local.sequence != engine.head:
                        await local.wait_for_change()
                    snapshot = engine.sync(GRANT)
                    assert snapshot.through.seq == 212 + writes and len(snapshot.upserts) == 78
                    assert {r.key: r for r in await local.read()} == {
                        r.key: r for r in snapshot.upserts
                    }
                    assert link.offers == 2 and link.patches == int(retention == 128)
                    assert link.replaced == (retention == 2)
                    print(
                        f"{rate=} {writes=} {retention=} seq={local.sequence} rows={len(snapshot.upserts)} offers={link.offers} patches={link.patches}"
                    )

            return snapshot.through

    expected = asyncio.run(check())
    with closing(Replica(Ticket, str(next(tmp_path.glob("*.sqlite3"))))) as reopened:
        assert reopened.resume and reopened.resume.cursor == expected
