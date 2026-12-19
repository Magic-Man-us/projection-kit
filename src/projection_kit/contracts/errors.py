"""Failures callers can handle without parsing exception messages."""

from collections.abc import Iterator
from contextlib import contextmanager
from typing import ClassVar

__all__ = [
    "PaginationError",
    "ProjectionError",
    "ReplayError",
    "RevisionConflict",
    "StorageError",
    "TransientSourceError",
    "WorkspaceUnavailable",
    "WriterUnavailable",
]


@contextmanager
def optional_dependency(extra: str | tuple[str, ...], *packages: str) -> Iterator[None]:
    """Name the install extra for missing direct dependencies. Preserve unrelated errors."""
    try:
        yield
    except ModuleNotFoundError as exc:
        if exc.name not in packages:
            raise
        options = (extra,) if isinstance(extra, str) else extra
        install = " or ".join(f"projection-kit[{item}]" for item in options)
        raise ModuleNotFoundError(f"Missing {exc.name}. Install {install}", name=exc.name) from exc


class ProjectionError(Exception):
    """Catch operational failures shared by publishers and subscribers.

    Use the specific exception type for recovery and its code for a stable
    machine-readable category. Preserve the original cause when wrapping errors.
    """

    code: ClassVar[str] = "projection_error"


class RevisionConflict(ProjectionError, ValueError):
    """Source versions disagree. Resolve the conflicting data before retrying."""

    code: ClassVar[str] = "revision_conflict"


class PaginationError(ProjectionError, ValueError):
    """The source returned a blank or repeated token. Restart from the safe window."""

    code: ClassVar[str] = "pagination_error"


class ReplayError(ProjectionError, ValueError):
    """A replay is inconsistent. Resume from committed progress or request a snapshot."""

    code: ClassVar[str] = "replay_error"


class WorkspaceUnavailable(ProjectionError, RuntimeError):
    """The subscription cannot serve this read. Check its status before retrying."""

    code: ClassVar[str] = "workspace_unavailable"


class StorageError(ProjectionError):
    """A storage operation failed. Inspect __cause__ for the underlying driver error."""

    code: ClassVar[str] = "storage_error"


class TransientSourceError(ProjectionError):
    """Raise from an adapter to request a paced retry after a temporary failure."""

    code: ClassVar[str] = "transient_source"


class WriterUnavailable(StorageError):
    """Ownership is busy or lost. Reopen the writer before publishing again."""

    code: ClassVar[str] = "writer_unavailable"


def retryable(exc: Exception) -> bool:
    """Whether the HTTP consumer can retry a subscription after backoff."""
    return isinstance(exc, (TransientSourceError, WriterUnavailable, ConnectionError, TimeoutError))
