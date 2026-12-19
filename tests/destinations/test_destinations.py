import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager

import pytest
from pydantic import BaseModel

from projection_kit import Scope, open_projection
from projection_kit.contracts.adapters import ModelAdapter
from projection_kit.contracts.models import Cursor, Frame
from projection_kit.destinations.delivery import deliver

pytestmark = pytest.mark.integration


class Item(BaseModel):
    name: str


adapter = ModelAdapter(source=Item, key=lambda x: x.name, topics=lambda x: {"team"})
scope = Scope(reader="test", policy_version="1", topics=frozenset({"team"}))


class Consumer:
    def __init__(self) -> None:
        self.cursor: Cursor | None = None
        self.entered = asyncio.Event()
        self.resume = asyncio.Event()
        self.calls = 0

    async def checkpoint(self) -> Cursor | None:
        return self.cursor

    @asynccontextmanager
    async def transaction(
        self, previous: Cursor | None, through: Cursor, *, replace: bool
    ) -> AsyncIterator[Callable[[Frame[Item]], Awaitable[None]]]:
        assert previous == self.cursor

        async def write(frame: Frame[Item]) -> None:
            self.calls += 1
            assert replace == (frame.start is None)
            self.entered.set()
            await self.resume.wait()

        yield write
        self.cursor = through


def test_blocked_destination_is_independent_and_cancels() -> None:
    async def run() -> None:
        async with open_projection(Item) as publisher, asyncio.timeout(5):
            stalled, healthy = Consumer(), Consumer()
            healthy.resume.set()
            task = asyncio.create_task(deliver(publisher, scope, stalled, live=True))
            await stalled.entered.wait()
            await publisher.commit([adapter.adapt(Item(name="a"), revision=1)])
            result = await deliver(publisher, scope, healthy)
            assert result.seq == 1 and healthy.cursor == result
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert stalled.cursor is None
            stalled.resume.set()
            assert await deliver(publisher, scope, stalled) == result

    asyncio.run(run())


def test_truncated_snapshot_cannot_advance_progress() -> None:
    from unittest.mock import patch

    from projection_kit import Settings, SQLite
    from projection_kit.contracts.errors import ReplayError

    async def run() -> None:
        async with open_projection(Item, Settings(backend=SQLite(), chunk_size=1)) as writer:
            await writer.commit([adapter.adapt(Item(name=name), revision=1) for name in "abc"])
            frames = [frame async for frame in writer.catchup(scope)]
            consumer = Consumer()
            consumer.resume.set()
            for parts in (frames[:1], frames[1:], frames[::2]):

                async def broken(
                    *args: object, parts: list[Frame[Item]] = parts
                ) -> AsyncIterator[Frame[Item]]:
                    for frame in parts:
                        yield frame

                with patch.object(writer, "catchup", broken), pytest.raises(ReplayError):
                    await deliver(writer, scope, consumer)
                assert consumer.cursor is None
            assert await deliver(writer, scope, consumer) == frames[-1].through

    asyncio.run(run())


def test_live_reconnect_reloads_after_lost_ack() -> None:
    from functools import partial

    from projection_kit.ingestion.scheduling import run_polling

    class Reconnecting(Consumer):
        @asynccontextmanager
        async def transaction(
            self, previous: Cursor | None, through: Cursor, *, replace: bool
        ) -> AsyncIterator[Callable[[Frame[Item]], Awaitable[None]]]:
            async with super().transaction(previous, through, replace=replace) as write:
                yield write
            if previous is None:
                raise TimeoutError
            self.done.set()

        done = asyncio.Event()

    async def run() -> None:
        async with open_projection(Item) as writer, asyncio.timeout(5):
            consumer = Reconnecting()
            consumer.resume.set()
            task = asyncio.create_task(
                run_polling(
                    partial(deliver, writer, scope, consumer, live=True),
                    retry_delay=lambda exc, n: (
                        0.001 if isinstance(exc, TimeoutError) and n == 1 else None
                    ),
                )
            )
            try:
                await consumer.entered.wait()
                await writer.commit([adapter.adapt(Item(name="a"), revision=1)])
                await consumer.done.wait()
                assert consumer.calls == 2 and consumer.cursor and consumer.cursor.seq == 1
            finally:
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task

    asyncio.run(run())


def test_same_generation_cannot_replace_newer_state() -> None:
    from projection_kit.contracts.errors import ReplayError

    async def run() -> None:
        async with open_projection(Item) as writer:
            consumer = Consumer()
            consumer.resume.set()
            ahead = Cursor(binding=writer.binding(scope), seq=writer.head + 1)
            consumer.cursor = ahead
            with pytest.raises(ReplayError, match="regressed"):
                await deliver(writer, scope, consumer)
            assert consumer.cursor == ahead and consumer.calls == 0

    asyncio.run(run())
