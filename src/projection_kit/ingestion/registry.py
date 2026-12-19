"""Coordinate already-owned partitions without coupling their failure domains."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from .scheduling import PollingJob, _running

__all__ = ["ProjectionRegistry"]


class ProjectionRegistry:
    """Coordinate independent pollers while the caller owns their writers.

    Register jobs before entering running(). Check failures for terminal errors
    by name while the remaining jobs continue polling.
    """

    def __init__(self) -> None:
        self._jobs: dict[str, PollingJob] = {}
        self._running = False
        self._failures: dict[str, Exception] = {}

    def register(self, name: str, job: PollingJob) -> None:
        """Add one job before starting the registry.

        Args:
            name: Unique nonblank label used to report failures.
            job: Poller for a projection generation with no other registered job.

        Raises:
            ValueError: Name is blank, duplicated or the generation is already registered.
            RuntimeError: The registry is running.
        """
        if self._running:
            raise RuntimeError("cannot register while polling")
        if not name.strip() or name in self._jobs:
            raise ValueError("projection names must be unique and nonempty")
        if any(existing.generation == job.generation for existing in self._jobs.values()):
            raise ValueError("projection already has a poller")
        self._jobs[name] = job

    @property
    def failures(self) -> dict[str, Exception]:
        """Terminal failures since startup, including unexpected worker cancellation."""
        return self._failures.copy()

    @asynccontextmanager
    async def running(self) -> AsyncIterator[None]:
        """Run registered jobs and join their workers before storage closes.

        Yields:
            None. Registered jobs run concurrently. Inspect failures for individual jobs that
            stop.

        Raises:
            RuntimeError: This registry is already running.
        """
        if self._running:
            raise RuntimeError("registry already running")
        self._running = True
        self._failures.clear()
        try:
            async with _running(
                ((name, job.run) for name, job in self._jobs.items()), self._failures
            ):
                yield
        finally:
            self._running = False
