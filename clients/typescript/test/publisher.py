"""Capture real ASGI responses for the TypeScript transport, without opening a port."""

import asyncio
import json
import os

import httpx

from examples.demo import Selection, Ticket, edit
from projection_kit import Scope
from projection_kit.contracts.wire import ResponseEnvelope
from projection_kit.publication.engine import Engine
from projection_kit.storage.journal import Journal
from projection_kit.transport.api import create_app
from tests.support.host import identify


async def authorize(reader: str, query: Selection) -> Scope | None:
    if reader == "correct" and query.team == "payments":
        return Scope(reader=reader, policy_version="1", topics=frozenset({"payments"}))
    return None


async def main() -> None:
    with Journal(Ticket) as journal:
        engine = Engine(journal)
        engine.apply([edit("T1", 1, "opén"), edit("secret", 1, "private", "other")])
        app = create_app(
            engine, Selection, authorize, identify=identify, signing_key=os.urandom(32)
        )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers={"Authorization": "Bearer correct"},
        ) as client:
            body = {"request_id": "demo", "data": {"team": "payments"}, "live": False}
            first = await client.post("/v1/sync", json=body)
            first.raise_for_status()
            response = ResponseEnvelope[Ticket].model_validate_json(first.text.splitlines()[1][6:])
            assert response.resume and "secret" not in first.text
            engine.apply([edit("T1", 2, "done")])
            body["resume"] = response.resume.model_dump(mode="json")
            second = await client.post("/v1/sync", json=body)
            second.raise_for_status()
            print(json.dumps([first.text, second.text]))


if __name__ == "__main__":
    asyncio.run(main())
