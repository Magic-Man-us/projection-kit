"""Serialize replica I/O on one thread and bound expensive work across clients."""

import asyncio
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import AsyncExitStack, ExitStack, contextmanager
from contextvars import copy_context
from pathlib import Path
from threading import Condition

from ..contracts.errors import WorkspaceUnavailable
from ..replica.group import BoundReplica
from ..storage.sqlite import ownership
from .subscriptions import Channel

__all__: tuple[str, ...] = ()

# Each client already serializes its own SQLite work. Also limit simultaneous
# full snapshot verification and large reads across clients in this process.
BULK_ROWS = 1_000


class BulkReads:
    """Process-wide slots shared across workspace threads and event loops."""

    def __init__(self, capacity: int) -> None:
        self.changed = Condition()
        self.available = capacity

    @contextmanager
    def slot(self, withdrawn: Callable[[], bool]) -> Iterator[None]:
        """Only a worker that acquired a slot may release it, after SQLite returns."""
        with self.changed:
            self.changed.wait_for(lambda: withdrawn() or self.available > 0)
            if withdrawn():
                raise WorkspaceUnavailable("bulk operation withdrawn before admission")
            self.available -= 1
        try:
            yield
        finally:
            with self.changed:
                self.available += 1
                self.changed.notify()


bulk_reads = BulkReads(4)


class ReplicaWorker:
    """Own the SQLite executor, its admission gate and the locks for this workspace."""

    def __init__(self) -> None:
        self.gate = asyncio.Lock()
        self._pool: ThreadPoolExecutor

    async def call[**P, R](self, fn: Callable[P, R], *args: P.args, **kwargs: P.kwargs) -> R:
        """Run one operation in the caller's context, including its telemetry providers."""
        async with self.gate:
            return await asyncio.get_running_loop().run_in_executor(
                self._pool, copy_context().run, lambda: fn(*args, **kwargs)
            )

    async def open(
        self, stack: AsyncExitStack, directory: Path, channels: dict[str, Channel]
    ) -> dict[str, BoundReplica]:
        """Acquire every lock before opening any replica.

        The caller unwinds the stack after shutdown or failed startup. Queue
        file closure on the same executor before shutting the thread down,
        including when cancellation interrupts a partial open.
        """
        self._pool = stack.enter_context(ThreadPoolExecutor(1, thread_name_prefix="projection"))
        await self.call(directory.mkdir, mode=0o700, parents=True, exist_ok=True)
        files = ExitStack()
        stack.push_async_callback(self.call, files.close)

        def open_files() -> dict[str, BoundReplica]:
            for channel in channels.values():
                files.enter_context(ownership(Path(channel.path).resolve()))
            return {name: channel.open(files) for name, channel in channels.items()}

        return await self.call(open_files)


def clear_all(targets: dict[str, BoundReplica]) -> None:
    """Run every independent SQLite transaction even if one fails."""
    with ExitStack() as files:
        for target in reversed(targets.values()):
            files.callback(target._clear)
