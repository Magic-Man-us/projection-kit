"""Run a single Node request against the real ASGI writer and a disposable database."""

import asyncio
import json
import sys

import httpx
from publisher import authorize
from sqlalchemy.ext.asyncio import create_async_engine

from examples.demo import Selection, Ticket
from projection_kit.documents.models import RetentionPolicy, WriteRequest
from projection_kit.documents.repository import DocumentRepository
from projection_kit.publication.engine import Engine
from projection_kit.storage.journal import Journal
from projection_kit.transport.api import create_app
from projection_kit.transport.write_api import Writer, add_ingestion
from tests.support.host import identify


async def permit(actor: str, batch: WriteRequest[Ticket]) -> Writer | None:
    if actor == "producer" and all(item.key.startswith("T") for item in batch.records):
        return Writer(actor=actor)
    return None


async def main() -> None:
    request = json.load(sys.stdin)
    db = create_async_engine("sqlite+aiosqlite:///" + sys.argv[1])
    try:
        repo = DocumentRepository(Ticket, db, partition="demo", collection="tickets")
        await repo.install()
        with Journal(Ticket) as journal:
            app = create_app(
                Engine(journal), Selection, authorize, identify=identify, signing_key=bytes(32)
            )
            add_ingestion(app, repo, permit, identify=identify)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                response = await client.post(
                    request["path"], headers=request["headers"], content=request["body"]
                )
            await repo.prune(RetentionPolicy(keep_receipts=1))
            ticket = await repo.get("T1")
            print(
                json.dumps(
                    {
                        "status": response.status_code,
                        "body": response.json(),
                        "stored": ticket.status if ticket else None,
                    }
                )
            )
    finally:
        await db.dispose()


if __name__ == "__main__":
    asyncio.run(main())
