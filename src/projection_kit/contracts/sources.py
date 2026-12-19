"""Incremental source and retry contracts shared by the writer and poller."""

from collections.abc import Callable
from typing import Protocol

from pydantic import BaseModel

from .models import Page

__all__ = ["RetryDelay", "Source"]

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
