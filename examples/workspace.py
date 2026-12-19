"""Run a subscriber against examples.service using only the client extra."""

import asyncio
import os
from pathlib import Path

from examples.demo import local_tickets, show


async def main() -> None:
    async with local_tickets(
        "http://127.0.0.1:8000/v1/sync", Path("replicas"), os.environ["PROJECTION_TOKEN"]
    ) as repo:
        await show(repo)


if __name__ == "__main__":
    asyncio.run(main())
