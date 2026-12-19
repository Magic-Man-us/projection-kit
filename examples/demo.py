"""Run with python demo.py after installing projection-kit[http,client].

Keep optional imports in the functions that need them so the separate publisher,
subscriber and offline examples can reuse this file with only their own extras.
"""

import asyncio
import secrets
import socket
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, aclosing, asynccontextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

from pydantic import BaseModel, ConfigDict, Field

from projection_kit import Observation, Projection, Row, Scope, open_projection
from projection_kit.contracts.catalog import Catalog
from projection_kit.query.models import Predicate, View

if TYPE_CHECKING:
    import httpx
    from fastapi import FastAPI
    from starlette.types import ASGIApp

    from projection_kit.workspace.client import LocalRepository
    from projection_kit.workspace.subscriptions import WorkspaceIdentity


class Selection(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    team: str = Field(json_schema_extra={"audit": True})


class Ticket(BaseModel):
    model_config = ConfigDict(frozen=True)
    status: str


def edit(key: str, revision: int, status: str, team: str = "payments") -> Observation[Ticket]:
    row = Row[Ticket](key=key, topics=frozenset({team, key}), value=Ticket(status=status))
    return Observation[Ticket](key=key, revision=revision, row=row)


def initial_tickets() -> list[Observation[Ticket]]:
    """Create a fresh inventory for the embedded and polling examples."""
    return [edit(f"T{i}", i, "open") for i in range(1, 5)]


def ticket_app(engine: Projection[Ticket], token: bytes, signing_key: bytes) -> "FastAPI":
    """Expose the named channel used by the workspace. Demo credentials are local only."""
    from fastapi import Request
    from fastapi.security import HTTPBearer

    from projection_kit.transport.api import create_multiplex_app
    from projection_kit.transport.channels import channel

    if not token:
        raise ValueError("a demo token is required")

    scheme = HTTPBearer(auto_error=False)

    async def identify(request: Request) -> str | None:
        value = await scheme(request)
        if value and secrets.compare_digest(value.credentials.encode(), token):
            return "demo"
        return None

    async def authorize(reader: str, query: Selection) -> Scope | None:
        if query.team != "payments":
            return None
        return Scope(reader=reader, topics=frozenset({"payments"}), policy_version="1")

    catalog = Catalog.from_model(Ticket, include={"status"})
    return create_multiplex_app(
        [channel("tickets", engine, Selection, authorize, catalog=catalog)],
        identify=identify,
        signing_key=signing_key,
    )


OPEN = View(filter=Predicate(field="status", op="eq", value="open"))


@asynccontextmanager
async def tickets(
    url: str,
    directory: Path,
    identity: "WorkspaceIdentity",
    http_factory: Callable[[], "httpx.AsyncClient"],
) -> AsyncIterator["LocalRepository[Ticket]"]:
    """Enter once per workspace. Callers share the repository until shutdown."""
    from projection_kit.workspace.client import ProjectionClient

    # Reuse the URL (including port), directory, identity, model and selection
    # on restart. Changing the endpoint selects another SQLite file.
    client = ProjectionClient(
        url, directory=directory, identity=identity, http_factory=http_factory
    )
    repo = client.subscribe("tickets", Ticket, Selection(team="payments"))
    async with client:
        await client.wait_until_ready()
        yield repo


async def show(repo: "LocalRepository[Ticket]") -> None:
    """A view only needs its typed repository."""
    rows = await repo.read(OPEN, require_ready=True)
    print("Open tickets", [row.key for row in rows])


def local_tickets(
    url: str, directory: Path, token: str
) -> AbstractAsyncContextManager["LocalRepository[Ticket]"]:
    """Supply the local fixture's identity and credentials at the application boundary."""

    import httpx

    from projection_kit.workspace.subscriptions import WorkspaceIdentity

    def make_http() -> httpx.AsyncClient:
        return httpx.AsyncClient(headers={"Authorization": f"Bearer {token}"}, trust_env=False)

    identity = WorkspaceIdentity(
        environment="local",
        tenant="example",
        principal="demo",
        policy_version="1",
        schema_version="ticket-v1",
    )
    return tickets(url, directory, identity, make_http)


@asynccontextmanager
async def serve(app: "ASGIApp") -> AsyncIterator[str]:
    """Keep a loopback server alive until context exit."""
    import uvicorn

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        sock.listen()
        server = uvicorn.Server(
            uvicorn.Config(
                app, log_level="error", lifespan="off", ws="none", timeout_graceful_shutdown=2
            )
        )
        serving = asyncio.create_task(server.serve(sockets=[sock]))
        try:
            yield f"http://127.0.0.1:{sock.getsockname()[1]}"
        finally:
            server.should_exit = True
            await serving


async def main() -> None:
    token = secrets.token_hex(32)
    async with open_projection(Ticket) as writer:
        await writer.commit(initial_tickets())
        app = ticket_app(writer, token.encode(), secrets.token_bytes(32))
        async with serve(app) as host:
            url = host + "/v1/sync"
            with TemporaryDirectory() as directory:
                path = Path(directory)
                async with local_tickets(url, path, token) as repo:
                    await show(repo)
                    async with aclosing(repo.watch(OPEN)) as pages:
                        await anext(pages)
                        await writer.commit([edit("T1", 5, "closed")])
                        async with asyncio.timeout(10):
                            async for page in pages:
                                if all(row.key != "T1" for row in page):
                                    print("Live update", [row.key for row in page])
                                    break

                # Change a second ticket while the workspace is offline.
                await writer.commit([edit("T2", 6, "closed")])
                async with local_tickets(url, path, token) as reopened:
                    row = await reopened.get("T2", require_ready=True)
                    if row is None or row.value.status != "closed":
                        raise RuntimeError("Missing offline edit")
                    print("After reconnect", row.key, row.value.status)
                    await show(reopened)


if __name__ == "__main__":
    asyncio.run(main())
