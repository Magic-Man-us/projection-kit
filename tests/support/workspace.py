"""Host-owned workspace contracts and grants used by guide and integration tests."""

from pathlib import Path

import httpx

from projection_kit import Scope
from projection_kit.contracts.models import Contract
from projection_kit.documents.models import WriteRequest
from projection_kit.transport.write_api import Writer
from projection_kit.workspace.client import ProjectionClient


class Selection(Contract):
    team: str


class Source(Contract):
    status: str
    private: str


def session(url: str, workspace: Path) -> ProjectionClient:
    return ProjectionClient(
        url + "/v1/sync",
        identity="testing:me",
        directory=workspace,
        http_factory=lambda: httpx.AsyncClient(
            headers={"Authorization": "Bearer read"}, trust_env=False
        ),
    )


async def grant(token: str, q: Selection) -> Scope | None:
    if token != "read" or q.team != "ci":
        return None
    return Scope(reader="me", topics=frozenset({"ci"}), policy_version="1")


async def authorize(token: str, batch: WriteRequest[Source]) -> Writer | None:
    if token == "write" and all(r.key != "protected" for r in batch.records):
        return Writer(actor="publisher")
    return None
