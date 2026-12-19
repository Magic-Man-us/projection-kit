"""An adapter owns source-specific pagination, revisions and topic keys."""

import asyncio
from contextlib import aclosing

from examples.demo import Ticket as Ticket
from examples.demo import edit as edit
from examples.demo import initial_tickets
from projection_kit import Page, Scope
from projection_kit.configuration.writer import PollSettings
from projection_kit.ingestion.polling import Poller
from projection_kit.publication.engine import Engine
from projection_kit.replica.sqlite import Replica
from projection_kit.storage.journal import Journal


class Fixture:
    def __init__(self) -> None:
        self.rows = initial_tickets()

    async def fetch(self, since: int, until: int, token: str | None) -> Page[Ticket]:
        # Deliberate overlap exercises idempotent writes.
        return Page[Ticket](observations=tuple(self.rows))


async def main() -> None:
    source = Fixture()
    scope = Scope(reader="B", policy_version="1", topics=frozenset({"payments"}))
    with Journal(Ticket) as journal, Replica(Ticket) as local:
        engine = Engine(journal, capacity=4)
        poller = Poller(engine, source, settings=PollSettings(interval=0.01))
        await poller.scan()
        async with aclosing(engine.watch(scope)) as stream:
            local.apply(await anext(stream))
            source.rows[1] = edit("T2", 5, "responded")
            await poller.scan()
            frame = await anext(stream)
            print(frame.sse())
            local.apply(frame)
        source.rows[3] = edit("T4", 6, "responded")
        await poller.scan()
        source.rows[0] = edit("T1", 7, "responded")
        await poller.scan()
        replay = engine.sync(scope, local.cursor)
        local.apply(replay)
        print("Replayed", [r.key for r in replay.upserts], "through", replay.through.seq)


if __name__ == "__main__":
    asyncio.run(main())
