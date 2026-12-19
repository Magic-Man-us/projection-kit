"""Bounded, fair fan-in. Each iterator stays in its own task for its entire lifetime."""

import asyncio
import logging
from collections.abc import AsyncGenerator, Mapping
from contextlib import aclosing
from dataclasses import dataclass, field

from ..contracts.errors import ProjectionError
from ..observability.logs import failure

__all__: tuple[str, ...] = ()

logger = logging.getLogger(__name__)


@dataclass(slots=True)
class Ready[T]:
    name: str
    item: T | Exception
    _retired: set[str]
    _ack: asyncio.Future[None] = field(
        default_factory=lambda: asyncio.get_running_loop().create_future()
    )

    def retire(self) -> None:
        """Close this source after its current item, without touching its siblings."""
        # A cancelled producer may have already cancelled its acknowledgement.
        self._retired.add(self.name)
        self._release()

    def _release(self) -> None:
        if not self._ack.done():
            self._ack.set_result(None)


async def merge[T](sources: Mapping[str, AsyncGenerator[T]]) -> AsyncGenerator[Ready[T]]:
    """One outstanding item per source, FIFO among ready sources, no unbounded read-ahead."""
    # Reserve space for a completion marker even when cancelled with a queued frame.
    queue: asyncio.Queue[Ready[T] | asyncio.Task[None]] = asyncio.Queue(maxsize=2 * len(sources))

    retired: set[str] = set()

    async def offer(name: str, item: T | Exception) -> bool:
        ready: Ready[T] = Ready(name, item, retired)
        queue.put_nowait(ready)
        await ready._ack
        return name not in retired

    async def pump(name: str, source: AsyncGenerator[T]) -> None:
        try:
            async with aclosing(source):
                async for item in source:
                    if not await offer(name, item):
                        break
                    del item
        except Exception as exc:
            await offer(name, exc)

    # A completion callback also covers cancellation before the pump first runs.
    tasks = {asyncio.create_task(pump(k, v), name=f"projection:{k}"): k for k, v in sources.items()}
    for task in tasks:
        task.add_done_callback(queue.put_nowait)
    try:
        remaining = len(tasks)
        while remaining:
            ready = await queue.get()
            if isinstance(ready, asyncio.Task):
                remaining -= 1
                if not ready.cancelled():
                    ready.result()
                    continue
                ready = Ready(tasks[ready], ProjectionError("channel interrupted"), retired)
            elif ready._ack.cancelled():
                continue
            # A failing aclose() can follow a terminal delivery. Report cleanup
            # locally without sending a second error to an inactive subscription.
            if ready.name in retired:
                assert isinstance(ready.item, Exception)
                failure(logger, "channel.cleanup_failed", ready.item, will_retry=False)
            else:
                yield ready
            ready._release()
            # Both pump and queue must drop the acknowledged delivery before idling.
            del ready
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
