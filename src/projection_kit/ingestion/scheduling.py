"""Pace scan requests and own retry, cancellation and worker supervision."""

import asyncio
import logging
import time
from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from functools import partial
from math import ceil

from ..configuration.defaults import valid_duration
from ..contracts.errors import ProjectionError, TransientSourceError
from ..contracts.sources import RetryDelay
from ..observability.logs import failure, record
from ..observability.signals import telemetry

__all__ = ["run_polling"]

logger = logging.getLogger(__name__)


def _retry(exc: Exception, attempt: int) -> float | None:
    if isinstance(exc, (ConnectionError, TimeoutError, TransientSourceError)):
        return min(1 << min(attempt - 1, 6), 60)
    return None


class _Paced[R](ABC):
    """One paced scan loop. Each source owns its cursor and commit semantics."""

    @abstractmethod
    async def scan(self) -> R:
        """Run one scan under the source's pacing and concurrency rules.

        Returns:
            The result defined by the concrete adapter, such as the number of committed row
            changes.
        """
        ...

    async def run(self, *, retry_delay: RetryDelay = _retry) -> None:
        """Poll until cancellation or a terminal failure.

        Args:
            retry_delay: Return seconds to wait for an exception and one-based
                attempt, or None to propagate it. By default only transient
                failures retry, with exponential backoff capped at 60 seconds.
        """
        await run_polling(self.scan, retry_delay=retry_delay)

    def running(
        self, *, retry_delay: RetryDelay | None = None
    ) -> AbstractAsyncContextManager[None]:
        """Run supervised scans in the background and join the worker on exit.

        Entry does not wait for backfill. Inspect the saved progress phase before
        serving a live inventory. Unexpected source cancellation raises a grouped
        ProjectionError in the owning task. Normal shutdown cancels polling.

        Args:
            retry_delay: Return a positive delay in seconds or None to stop.
                Omit to use the default transient failure backoff.

        Returns:
            An async context manager. Its worker starts in the background and is joined on
            exit.
        """
        worker = partial(self.run, retry_delay=_retry if retry_delay is None else retry_delay)
        return _running([(None, worker)])

    def __init__(self, interval: float, scan_interval: float | None = None):
        if not valid_duration(interval):
            raise ValueError("invalid poll interval")
        if scan_interval is not None and not valid_duration(scan_interval):
            raise ValueError("invalid scan interval")
        self.interval = interval
        self._scan_interval = scan_interval or 0.0
        self._next_request = 0.0
        self._next_window = 0.0
        self._started_at: float | None = None
        self._lock = asyncio.Lock()

    def _completed_window(self) -> None:
        """Only a successful window schedules the next one."""
        assert self._started_at is not None
        self._next_window = self._started_at + self._scan_interval

    async def _pace_request(self, earliest: float = 0.0) -> float:
        """Space all source requests, including sweeps that do not start a window."""
        deadline = max(self._next_request, earliest)
        await asyncio.sleep(max(0, deadline - time.monotonic()))
        now = time.monotonic()
        self._next_request = now + self.interval
        return now

    async def _pace(self, *, first: bool = True) -> None:
        """A restored continuation has no monotonic start in this process."""
        now = await self._pace_request(self._next_window if first else 0.0)
        if first or self._started_at is None:
            self._started_at = now


@asynccontextmanager
async def _running(
    workers: Iterable[tuple[str | None, Callable[[], Awaitable[None]]]],
    failures: dict[str, Exception] | None = None,
) -> AsyncIterator[None]:
    """Join workers before releasing storage and preserve a lone host exception."""
    tasks: dict[asyncio.Task[None], str | None] = {}
    reports: list[asyncio.Task[None]] = []

    async def supervise(name: str | None, run: Callable[[], Awaitable[None]]) -> None:
        try:
            await run()
        except Exception as exc:
            if failures is None or name is None:
                raise
            failures[name] = exc

    async def fail(exc: ProjectionError) -> None:
        raise exc

    def retire(task: asyncio.Task[None]) -> None:
        # TaskGroup ignores cancellation. Claim each worker once, even if the
        # host exits between worker completion and its scheduled callback.
        if task not in tasks:
            return
        name = tasks.pop(task)
        if isinstance(host_error, asyncio.CancelledError):
            return  # Event-loop shutdown cancels both the owner and its workers.
        interrupted = task.cancelled() if task.done() else task.cancelling() > 0
        if not interrupted:
            return
        error = ProjectionError("polling interrupted before shutdown")
        if failures is not None and name is not None:
            failures[name] = error
        elif host_error is not None:
            raise BaseExceptionGroup("polling and host failed", [host_error, error])
        else:
            reports.append(group.create_task(fail(error)))

    host_error: BaseException | None = None
    try:
        async with asyncio.TaskGroup() as group:
            for name, run in workers:
                task = group.create_task(supervise(name, run), name=name)
                tasks[task] = name
                task.add_done_callback(retire)
            try:
                yield
            except BaseException as exc:
                host_error = exc
                raise
            finally:
                pending = tuple(tasks)
                for task in pending:
                    retire(task)
                    task.cancel()
                # Finish failure delivery inside the group body. On Python 3.12
                # a child failing during __aexit__ can leave the host cancelling.
                if host_error is None and (pending or reports):
                    await asyncio.wait((*pending, *reports))
    except BaseExceptionGroup as errors:
        if (
            host_error is None
            or len(errors.exceptions) != 1
            or errors.exceptions[0] is not host_error
        ):
            raise
    # Re-raise outside the group handler to preserve the original cause.
    if host_error is not None:
        raise host_error


class _PollingJob(_Paced[int]):
    """A generation-bound writer job. Each scan returns its committed change count.

    Args:
        generation: Stable writer generation used by ProjectionRegistry.
        scan_interval: Minimum seconds between complete scan starts. Defaults to request spacing.
        interval: Positive seconds between scan starts.

    Raises:
        ValueError: An interval is nonpositive or nonfinite.
    """

    def __init__(self, generation: str, interval: float, scan_interval: float | None = None):
        super().__init__(interval, scan_interval)
        self.generation = generation

    @asynccontextmanager
    async def running(self, *, retry_delay: RetryDelay | None = None) -> AsyncIterator[None]:
        """Complete startup before serving and join the background loop on exit.

        Unexpected source cancellation fails the task group with ProjectionError.
        Closing the context cancels the worker normally.

        Args:
            retry_delay: Optional background retry policy. Return positive seconds
                or None to propagate the error. The initial scan always fails fast.

        Yields:
            None after the initial scan succeeds. Startup failures propagate before the
            caller enters the block.
        """
        await self.scan()
        async with super().running(retry_delay=retry_delay):
            yield


async def run_polling(
    scan: Callable[[], Awaitable[object]],
    *,
    retry_delay: RetryDelay = _retry,
) -> None:
    """Run paced scans until cancelled. Return None from retry_delay to fail closed.

    Each scan owns request spacing, including pagination. A custom policy can
    respect a provider retry header. Attempt numbers start at one.

    Args:
        scan: One asynchronous, paced scan.
        retry_delay: Return positive seconds to retry, or None to propagate.

    Raises:
        ValueError: The retry callback returned a nonpositive or nonfinite delay.
    """
    attempts = 0
    while True:
        try:
            await scan()
        except Exception as exc:
            attempts += 1
            delay = retry_delay(exc, attempts)
            if delay is None:
                failure(logger, "poll.failed", exc, will_retry=False)
                raise
            if not valid_duration(delay):
                raise ValueError("invalid retry delay") from exc
            telemetry()._count("retries")
            failure(logger, "poll.retry", exc, will_retry=True, retry_seconds=ceil(delay))
            await asyncio.sleep(delay)
        else:
            if attempts:
                record(logger, logging.INFO, "poll.recovered", "Polling recovered")
            attempts = 0
            # A source can return immediately even on success. Yield so an idle
            # callback cannot starve cancellation or another registered job.
            await asyncio.sleep(0)
