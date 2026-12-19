"""Keep ownership until worker completion, even during cancellation."""

import asyncio
from collections.abc import Callable
from contextvars import copy_context

__all__: tuple[str, ...] = ()


async def finish[R](work: asyncio.Future[R], *, on_cancel: Callable[[], None] | None = None) -> R:
    """Join owned work before propagating cancellation, even after repeated requests.

    Signal cooperative stop once. Surface cleanup failures to the owner instead
    of leaving exceptions on a detached task.
    """
    cancelled = None
    while not work.done():
        try:
            await asyncio.shield(work)
        except asyncio.CancelledError as exc:
            if cancelled is None:
                cancelled = exc
                if on_cancel is not None:
                    on_cancel()
    result = work.result()
    if cancelled is not None:
        raise cancelled
    return result


async def run_owned[R, *Args](
    work: Callable[[*Args], R], /, *args: *Args, on_cancel: Callable[[], None] | None = None
) -> R:
    """Join thread work before releasing its inputs, file or admission slot."""
    # asyncio.run cancels every task on shutdown, including shielded to_thread
    # tasks. Keep the executor future itself so completion still means thread exit.
    worker = asyncio.get_running_loop().run_in_executor(None, copy_context().run, work, *args)
    return await finish(worker, on_cancel=on_cancel)
