"""Resumable timestamp windows for inventories with authoritative point lookups."""

import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Protocol, Self

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator, model_validator

from ..configuration.defaults import positive_int
from ..configuration.writer import PollSettings
from .polling import _check_cursor
from .scheduling import _Paced

__all__ = ["Phase", "Progress", "WindowPage", "WindowPoller", "WindowSource"]


class Phase(StrEnum):
    """Current stage of a timestamp inventory scan."""

    BACKFILL = "backfill"
    CATCHUP = "catchup"
    LIVE = "live"


def _utc(value: datetime) -> datetime:
    """Compare instants and subtract elapsed time even across local clock changes."""
    if value.utcoffset() is None:
        raise ValueError("a timezone-aware cutoff is required")
    return value.astimezone(UTC)


class Progress(BaseModel):
    """Persist the UTC bounds and continuation together with the page.

    Args:
        phase: Backfill, catch-up or live polling.
        watermark: Last complete cutoff or initial backfill cutoff.
        since: Frozen lower bound for a continued update window.
        until: Upper bound paired with the cursor.
        cursor: Opaque continuation, absent between windows.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)
    phase: Phase
    watermark: AwareDatetime
    since: AwareDatetime | None = None
    until: AwareDatetime | None = None
    cursor: str | None = Field(default=None, pattern=r"\S")

    @field_validator("watermark", "since", "until")
    @classmethod
    def _normalize(cls, value: datetime | None) -> datetime | None:
        return _utc(value) if value is not None else None

    @model_validator(mode="after")
    def consistent(self) -> Self:
        """Reject changed backfill bounds or a non-advancing continuation.

        Returns:
            The progress record with its original continuation bounds.

        Raises:
            ValueError: The continuation bounds or backfill cutoff are inconsistent.
        """
        if (self.cursor is None) != (self.until is None):
            raise ValueError("cursor and upper bound must be stored together")
        if self.since is not None and (
            self.cursor is None or self.phase == Phase.BACKFILL or self.since > self.watermark
        ):
            raise ValueError("invalid continuation lower bound")
        if self.until is not None:
            if self.phase == Phase.BACKFILL and self.until != self.watermark:
                raise ValueError("backfill cutoff changed")
            if self.phase != Phase.BACKFILL and self.until <= self.watermark:
                raise ValueError("non-advancing scan window")
        return self


@dataclass(frozen=True, slots=True)
class WindowPage[T]:
    """Return one bounded fetch from a timestamp source.

    Args:
        rows: Source records in page order.
        cursor: Next continuation or None after the last page.
    """

    rows: list[T]
    cursor: str | None = None


class WindowSource[T](Protocol):
    """Supply a paginated inventory, transactional persistence and deletion verification."""

    async def fetch(
        self, since: datetime | None, until: datetime | None, cursor: str | None
    ) -> WindowPage[T]:
        """No lower bound means backfill. No bounds means inventory.

        Args:
            since: Inclusive lower bound for updated records.
            until: Exclusive cutoff. An edit at this instant belongs to the next
                window, even when overlap is zero.
            cursor: Continuation returned with the previous page.

        Returns:
            One page with a continuation cursor, or a final page with cursor set to None.
        """
        ...

    async def persist(self, rows: list[T], progress: Progress | None) -> None:
        """Atomically apply rows and any supplied checkpoint.

        Args:
            rows: Page to apply idempotently.
            progress: Checkpoint to save, or None to retain the existing one.
        """
        ...

    async def keys(self) -> set[str]:
        """Collect local membership for the next sweep.

        Returns:
            An independent set of local keys. Reconciliation removes candidates from this set
            as it visits remote rows.
        """
        ...

    def key(self, row: T) -> str:
        """Extract a stable identifier.

        Args:
            row: Source record from the current page.

        Returns:
            The same stable identifier used by keys() and verify().
        """
        ...

    async def verify(self, key: str) -> None:
        """Resolve a possibly absent record before changing local membership.

        Args:
            key: Candidate missing from the sweep.
        """
        ...


class WindowPoller[T](_Paced[None]):
    """Single-owner inventory scan with one reconciliation operation per live page.

    Args:
        source: Host adapter owning fetch, persistence and membership checks.
        progress: Last committed scan progress.
        settings: Shared request, window, overlap and checkpoint policy. Backfill
            and continuation pages use request spacing alone.
        interval: Minimum seconds per page when not using settings.
        overlap_seconds: Live overlap in whole seconds when not using settings.
        checkpoint_seconds: Routine live save cadence without settings. Zero saves every page.
        reconcile_seconds: Minimum delay in seconds before another membership sweep.

    Raises:
        ValueError: Settings were mixed with individual pacing options,
            reconciliation was configured twice, or a duration is invalid.
            Use positive intervals and nonnegative whole overlap and checkpoint seconds.
    """

    def __init__(
        self,
        source: WindowSource[T],
        progress: Progress,
        *,
        settings: PollSettings | None = None,
        interval: float | None = None,
        overlap_seconds: int | None = None,
        checkpoint_seconds: int | None = None,
        reconcile_seconds: int | None = None,
    ) -> None:
        if settings is not None and (
            interval is not None or overlap_seconds is not None or checkpoint_seconds is not None
        ):
            raise ValueError("pass settings or individual polling options, not both")
        if overlap_seconds is not None and (
            type(overlap_seconds) is not int or overlap_seconds < 0
        ):
            raise ValueError("overlap_seconds must be a nonnegative integer")
        policy = settings or PollSettings()
        super().__init__(policy.interval if interval is None else interval, policy.scan_interval)
        if reconcile_seconds is None:
            reconcile_seconds = policy.reconcile_seconds or 86400
        elif policy.reconcile_seconds is not None:
            raise ValueError("configure reconcile_seconds only once")
        positive_int("reconcile_seconds", reconcile_seconds)
        if checkpoint_seconds is not None and (
            type(checkpoint_seconds) is not int or checkpoint_seconds < 0
        ):
            raise ValueError("checkpoint_seconds must be a nonnegative integer")
        self.checkpoint_seconds = (
            policy.checkpoint_ms / 1000 if checkpoint_seconds is None else checkpoint_seconds
        )
        self.source = source
        self.progress = progress
        self.overlap = (
            timedelta(milliseconds=policy.overlap_ms)
            if overlap_seconds is None
            else timedelta(seconds=overlap_seconds)
        )
        self._interval = reconcile_seconds
        self._saved = time.monotonic()
        self.next_sweep = self._saved + reconcile_seconds
        self._seen = {progress.cursor} if progress.cursor else set()
        self._missing: set[str] | None = None
        self._verifying = False
        self._retry_sweep = False
        self._cursor: str | None = None
        self._sweep: set[str] = set()

    async def step(self, now: datetime | None = None) -> None:
        """Pace one page and advance only after the source transaction returns.

        Args:
            now: Timezone-aware cutoff for a new live window. By default the
                poller samples UTC after waiting for the request slot. A cutoff
                at or before the watermark skips pacing for a new window.
                A saved continuation always uses its original bounds.

        Raises:
            ValueError: The supplied cutoff has no timezone.
        """
        async with self._lock:
            await self._step(_utc(now) if now is not None else None)

    async def _step(self, now: datetime | None) -> None:
        p = self.progress
        boot = p.phase == Phase.BACKFILL
        until = p.until or (p.watermark if boot else now)
        if not boot and until is not None and until <= p.watermark:
            return
        await self._pace(first=p.cursor is None)
        if until is None:
            until = datetime.now(UTC)
            if until <= p.watermark:
                return
        # Older checkpoints did not record the lower bound. Use the configured
        # overlap for those and freeze it on the next continuation.
        since = p.since
        if not boot and since is None:
            try:
                since = p.watermark - self.overlap
            except OverflowError:
                since = datetime.min.replace(tzinfo=UTC)
        page = await self.source.fetch(since, until, p.cursor)
        cursor = page.cursor
        _check_cursor(cursor, self._seen)
        if cursor:
            nxt = Progress(
                phase=p.phase, watermark=p.watermark, since=since, until=until, cursor=cursor
            )
        else:
            nxt = Progress(phase=Phase.CATCHUP if boot else Phase.LIVE, watermark=until)
        # Single-page live windows are safe to replay after restart.
        save = bool(
            cursor
            or p.cursor
            or p.phase != nxt.phase
            or time.monotonic() - self._saved >= self.checkpoint_seconds
        )
        await self.source.persist(page.rows, nxt if save else None)
        self.progress = nxt
        if save:
            self._saved = time.monotonic()
        if cursor:
            self._seen.add(cursor)
        else:
            self._seen.clear()
            if nxt.phase == Phase.LIVE:
                self._completed_window()

    async def reconcile_step(self) -> None:
        """Advance the membership sweep by one page or one point lookup.

        Return immediately if no sweep is due. The adapter verifies missing
        keys individually before changing local membership. A failed lookup
        leaves the candidate available for retry.
        """
        async with self._lock:
            await self._reconcile_step()

    async def _reconcile_step(self) -> None:
        if self._missing is None and time.monotonic() < self.next_sweep:
            return
        self._retry_sweep = True
        if self._missing is None:
            self._missing = await self.source.keys()
        await self._pace_request()
        if not self._verifying:
            page = await self.source.fetch(None, None, self._cursor)
            _check_cursor(page.cursor, self._sweep)
            await self.source.persist(page.rows, None)
            self._missing.difference_update(self.source.key(row) for row in page.rows)
            self._cursor = page.cursor
            if page.cursor:
                self._sweep.add(page.cursor)
            else:
                self._verifying = True
        elif self._missing:
            key = next(iter(self._missing))
            await self.source.verify(key)
            self._missing.remove(key)
        self._retry_sweep = False
        if self._verifying and not self._missing:
            self._missing = None
            self._verifying = False
            self._sweep.clear()
            self.next_sweep = time.monotonic() + self._interval

    async def scan(self) -> None:
        """Read one paced page and advance any due membership sweep in the live phase.

        If a sweep failed and the next window is still in the future, retry
        that sweep step alone. Inspect progress for the committed page position.
        """
        async with self._lock:
            # Retry failed inventory work at request pace without starving due live scans.
            if self._retry_sweep and time.monotonic() < self._next_window:
                await self._reconcile_step()
                return
            await self._step(None)
            if self.progress.phase == Phase.LIVE:
                await self._reconcile_step()
