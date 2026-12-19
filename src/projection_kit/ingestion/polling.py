"""A fixed window survives pagination. A failed window restarts from its safe lower bound."""

import logging
import time
from collections.abc import Awaitable, Callable
from typing import Protocol

from pydantic import BaseModel

from ..configuration.writer import PollSettings
from ..contracts.errors import PaginationError, RevisionConflict
from ..contracts.models import Observation, Page, Snapshot, require_model, validate_value
from ..contracts.sources import RetryDelay, Source
from ..observability.logs import record
from ..observability.signals import Operation, telemetry
from ..publication.batch import same_row
from ..publication.live import Projection
from ..publication.snapshots import SnapshotProjection
from .scheduling import PollingJob, run_polling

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
_DEFAULTS = PollSettings()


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
        require_model(response, "response")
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
        return self._page(validate_value(self._response, result, self._response.model_validate))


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
