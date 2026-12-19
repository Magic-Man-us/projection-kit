"""A fixed window survives pagination. A failed window restarts from its safe lower bound."""

import asyncio
import logging
import time
from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from functools import partial
from math import ceil
from typing import Protocol

from pydantic import BaseModel, Field, NonNegativeInt, PositiveInt

from ._defaults import CHECKPOINT_SECONDS, OVERLAP_SECONDS, POLL_SECONDS, valid_duration
from .batch import same_row
from .engine import Projection, SnapshotProjection
from .errors import PaginationError, ProjectionError, RevisionConflict, TransientSourceError
from .models import (
    Contract,
    Observation,
    Page,
    Snapshot,
    _require_model,
    _validate_value,
)
from .observability.logs import failure, record
from .observability.signals import Operation, telemetry

__all__ = [
    "PollSettings",
    "Poller",
    "PollingJob",
    "RequestSource",
    "RetryDelay",
    "SnapshotPoller",
    "SnapshotSource",
    "Source",
    "run_polling",
]

logger = logging.getLogger(__name__)


class PollSettings(Contract):
    """Control incremental scans and how much work a restart may repeat.

    Args:
        interval: Minimum seconds between request starts, including page fetches.
        scan_interval: Minimum seconds between window starts after success.
            Omit to use request spacing alone. Continuations and retries do not wait for this schedule.
        reconcile_seconds: Delay between membership sweeps for WindowPoller only.
        overlap_ms: Milliseconds to reread before the last completed window to
            catch late updates. Duplicate revisions are safe to replay.
        checkpoint_ms: Minimum elapsed window time in milliseconds between routine
            checkpoints. First and paginated windows also checkpoint on completion.
    """

    interval: float = Field(default=POLL_SECONDS, gt=0, allow_inf_nan=False)
    scan_interval: float | None = Field(default=None, gt=0, allow_inf_nan=False)
    reconcile_seconds: PositiveInt | None = None
    overlap_ms: NonNegativeInt = OVERLAP_SECONDS * 1000
    checkpoint_ms: NonNegativeInt = CHECKPOINT_SECONDS * 1000

    def _validate_incremental(self) -> None:
        """Check source compatibility before acquiring storage or using a direct poller."""
        if self.reconcile_seconds is not None:
            raise ValueError("reconcile_seconds requires WindowPoller")


_DEFAULTS = PollSettings()
type RetryDelay = Callable[[Exception, int], float | None]


class Source[T: BaseModel](Protocol):
    """Implement fetch to supply incremental pages to open_projection or Poller."""

    async def fetch(self, since: int, until: int, token: str | None) -> Page[T]:
        """Read one page without changing the window between requests.

        Args:
            since: Inclusive lower bound in Unix milliseconds.
            until: Exclusive upper bound in Unix milliseconds.
            token: Previous continuation, or None for the first request.

        Returns:
            A Page containing complete updates and explicit deletions. Set next_token
            to None only when this window is exhausted.
        """
        ...


class RequestSource[Q: BaseModel, R: BaseModel, T: BaseModel]:
    """Use an application's existing request, response and row models with Poller.

    Args:
        request: Build the SDK request from inclusive start and exclusive end
            (Unix milliseconds) and the opaque continuation, initially None.
        send: Await the host client with that request. The host owns transport,
            credentials, pacing and response decoding.
        response: Concrete Pydantic response class. Already validated SDK results pass
            through according to the model's revalidation settings.
        page: Convert the validated response to a Page. Keep approved records
            as Row.value and supply stable keys, revisions, topics, explicit
            removals and the next token. A missing record is not a deletion.

    Use only for sources that honor fixed change windows. Keep complete
    snapshots and ordered change feeds on their respective ingestion paths.

    Raises:
        TypeError: The response class is not a concrete Pydantic model. This
            check runs before the SDK client receives a request.
    """

    def __init__(
        self,
        *,
        request: Callable[[int, int, str | None], Q],
        send: Callable[[Q], Awaitable[R]],
        response: type[R],
        page: Callable[[R], Page[T]],
    ) -> None:
        _require_model(response, "response")
        self._request = request
        self._send = send
        self._response = response
        self._page = page

    async def fetch(self, since: int, until: int, token: str | None) -> Page[T]:
        """Fetch one page, leaving checkpointing and retry decisions to Poller.

        Args:
            since: Inclusive window start in Unix milliseconds.
            until: Exclusive window end in Unix milliseconds.
            token: Continuation from the previous response, or None.

        Returns:
            Mapped observations and continuation for this window.

        Raises:
            TypeError: The request factory returned a non-model.
            ValidationError: The client returned an invalid response.
        """
        request = self._request(since, until, token)
        if not isinstance(request, BaseModel):
            raise TypeError("request must return a Pydantic model")
        result = await self._send(request)
        return self._page(_validate_value(self._response, result, self._response.model_validate))


class SnapshotSource[T: BaseModel](Protocol):
    """Provide complete inventories when the source cannot report individual deletions."""

    async def fetch_snapshot(self) -> Snapshot[T]:
        """Fetch every live row from one source revision.

        Raise on any incomplete fetch. Returning a partial inventory risks deleting
        rows that were merely missing from the response.

        Returns:
            A complete, consistently versioned inventory and its expected row count.
        """
        ...


def _check_cursor(cursor: str | None, seen: set[str]) -> None:
    if cursor is not None and (not cursor.strip() or cursor in seen):
        raise PaginationError("invalid or repeated page token")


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


class PollingJob(_Paced[int]):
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
            telemetry().count("retries")
            failure(logger, "poll.retry", exc, will_retry=True, retry_seconds=ceil(delay))
            await asyncio.sleep(delay)
        else:
            if attempts:
                record(logger, logging.INFO, "poll.recovered", "Polling recovered")
            attempts = 0


class SnapshotPoller[T: BaseModel](PollingJob):
    """Reconcile all live keys in one transaction, deleting keys absent upstream.

    Args:
        engine: Dedicated writer containing only this source's inventory.
        source: Adapter that can return a complete, consistent snapshot.
        interval: Minimum seconds between fetch starts (default 60).

    Raises:
        ValueError: The interval is nonpositive or nonfinite.
    """

    def __init__(
        self, engine: SnapshotProjection[T], source: SnapshotSource[T], *, interval: float = 60
    ):
        super().__init__(engine.generation, interval)
        self.engine = engine
        self.source = source

    async def scan(self) -> int:
        """Compare a complete source inventory with the stored projection.

        Returns:
            Number of committed changes, including removals. An unchanged inventory returns
            zero.

        Raises:
            RevisionConflict: The revision went backwards or its contents changed
                without advancing the revision.
        """
        with telemetry().operation(Operation.POLL):
            async with self._lock:
                await self._pace()
                with telemetry().operation(Operation.FETCH):
                    snapshot = self.engine.contracts.snapshot.model_validate(
                        await self.source.fetch_snapshot()
                    )
                revision = snapshot.revision
                if revision < self.engine.watermark:
                    raise RevisionConflict("snapshot revision regressed")
                current = await self.engine._inventory()
                changes: list[Observation[T]] = []
                for row in snapshot.rows:
                    if not same_row(current.pop(row.key, None), row):
                        changes.append(Observation(key=row.key, revision=revision, row=row))
                changes.extend(Observation[T](key=k, revision=revision, row=None) for k in current)
                if revision == self.engine.watermark:
                    if changes:
                        raise RevisionConflict("snapshot changed within a revision")
                    return 0
                return await self.engine.commit(changes, revision)


class Poller[T: BaseModel](PollingJob):
    """Poll a paginated source using fixed, overlapping time windows.

    Args:
        engine: Writer whose watermark tracks completed windows in Unix milliseconds.
        source: Adapter that reads every page for the supplied bounds.
        settings: Reuse a PollSettings instance. Omit when supplying individual options.
        interval: Minimum seconds between request starts.
        overlap_ms: Milliseconds to reread to catch late updates.
        checkpoint_ms: Minimum milliseconds between routine durable checkpoints.

    Raises:
        ValueError: Settings and individual options were mixed, a duration is
            invalid, or reconcile_seconds was set for an incremental source.
            Use WindowPoller for membership reconciliation.
    """

    def __init__(
        self,
        engine: Projection[T],
        source: Source[T],
        *,
        settings: PollSettings | None = None,
        interval: float | None = None,
        overlap_ms: int | None = None,
        checkpoint_ms: int | None = None,
    ):
        policy = settings
        if policy is None:
            policy = PollSettings(
                interval=_DEFAULTS.interval if interval is None else interval,
                overlap_ms=_DEFAULTS.overlap_ms if overlap_ms is None else overlap_ms,
                checkpoint_ms=_DEFAULTS.checkpoint_ms if checkpoint_ms is None else checkpoint_ms,
            )
        elif interval is not None or overlap_ms is not None or checkpoint_ms is not None:
            raise ValueError("pass settings or individual polling options, not both")
        policy._validate_incremental()
        super().__init__(engine.generation, policy.interval, policy.scan_interval)
        self.engine = engine
        self.source = source
        self.overlap_ms = policy.overlap_ms
        self._completed = 0
        self.checkpoint_ms = policy.checkpoint_ms

    async def scan(self) -> int:
        """Commit one fixed time window, following all continuation tokens.

        Returns:
            Number of changed rows across all pages. An empty window or an idempotent replay
            can return zero.

        Raises:
            PaginationError: The adapter returned a blank or repeated continuation.
                Earlier pages may already be committed and will be safe to replay.
        """
        with telemetry().operation(Operation.POLL):
            async with self._lock:
                durable = self.engine.watermark
                mark = max(self._completed, durable)
                lower = max(0, mark - self.overlap_ms)
                upper = None
                token = None
                seen: set[str] = set()
                total = 0
                while True:
                    await self._pace(first=upper is None)
                    if upper is None:
                        upper = time.time_ns() // 1_000_000
                        if upper <= mark:
                            return 0
                    with telemetry().operation(Operation.FETCH):
                        page = self.engine.contracts.page.model_validate(
                            await self.source.fetch(lower, upper, token)
                        )
                    token = page.next_token
                    _check_cursor(token, seen)
                    due = not durable or upper - durable >= self.checkpoint_ms or bool(seen)
                    total += await self.engine.commit(
                        page.observations, upper if token is None and due else None
                    )
                    if token is None:
                        self._completed = upper
                        self._completed_window()
                        telemetry().seconds("poll_lag", max(0, time.time() - upper / 1000))
                        record(
                            logger,
                            logging.DEBUG,
                            "poll.committed",
                            "Poll window committed",
                            pages=len(seen) + 1,
                            change_count=total,
                            watermark_ms=upper,
                        )
                        return total
                    seen.add(token)
