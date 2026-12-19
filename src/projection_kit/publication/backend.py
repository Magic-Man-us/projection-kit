"""One configuration boundary. Local deployments never import a network driver."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import ExitStack, asynccontextmanager
from pathlib import Path

from pydantic import BaseModel

from ..configuration import defaults
from ..configuration.writer import Server, Settings, SQLite
from ..contracts.errors import WriterUnavailable, optional_dependency
from ..contracts.models import require_model
from ..contracts.sources import RetryDelay, Source
from .engine import Engine
from .snapshots import SnapshotProjection

__all__ = ["SQLite", "Server", "Settings", "open_projection"]


@asynccontextmanager
async def open_projection[T: BaseModel](
    model: type[T],
    settings: Settings | None = None,
    *,
    source: Source[T] | None = None,
    retry_delay: RetryDelay | None = None,
    wait: bool = False,
    initialize: bool = False,
) -> AsyncIterator[SnapshotProjection[T]]:
    """Own a typed projection for the lifetime of an async with block.

    Args:
        model: Concrete Pydantic class for Row.value.
        settings: Storage and replay configuration. Omit for temporary SQLite.
        source: Incremental adapter. The first scan finishes before entry, then
            polling continues in the background. Omit to call commit yourself.
        retry_delay: Optional application callback for background source failures.
            Receives the exception and one-based attempt. Return positive seconds
            or None to stop. Startup errors always propagate immediately.
        wait: Wait for an existing writer to release ownership. By default,
            fail immediately when another writer owns this partition.
        initialize: Create server tables on startup if True. Defaults to False.
            SQLite initializes automatically.

    Yields:
        The active writer. Exit joins the poller before closing storage.

    Raises:
        TypeError: The row type is not a concrete Pydantic model class.
        ValueError: Source options are incompatible. Checked before opening storage.
        ModuleNotFoundError: Install the extra matching the selected SQL backend.
        WriterUnavailable: Another writer owns the partition and wait is false.
        StorageError: Storage could not be opened. Initial scan errors also propagate.
        ExceptionGroup: Background failures may be grouped with concurrent host
            errors. A lone error from the context body propagates unchanged.

    Example:
        async with open_projection(Ticket) as writer:
            await writer.commit([Observation[Ticket](key="42", revision=3, row=None)])
    """
    require_model(model)
    if retry_delay is not None and source is None:
        raise ValueError("retry_delay requires a source")
    if settings is None:
        settings = Settings(backend=SQLite())
    if source is not None:
        settings.polling._validate_incremental()
    async with _storage(model, settings, wait, initialize) as owner:
        if source is None:
            yield owner
            return
        from ..ingestion.polling import Poller

        poller = Poller(owner, source, settings=settings.polling)
        async with poller.running(retry_delay=retry_delay):
            yield owner


@asynccontextmanager
async def _storage[T: BaseModel](
    model: type[T], settings: Settings, wait: bool, initialize: bool
) -> AsyncIterator[SnapshotProjection[T]]:
    """Acquire a single owner. Create server tables only on explicit initialization."""
    backend = settings.backend
    if isinstance(backend, SQLite):
        from ..storage.journal import Journal
        from ..storage.sqlite import ownership

        path = (
            None
            if backend.path == ":memory:"
            else await asyncio.to_thread(Path(backend.path).resolve)
        )
        with ExitStack() as stack:
            while True:
                try:
                    stack.enter_context(ownership(path))
                    break
                except WriterUnavailable:
                    if not wait:
                        raise
                    await asyncio.sleep(defaults.OWNER_RETRY_SECONDS)
            with Journal(model, backend.path, settings.retention) as journal:
                engine = Engine(journal, settings.capacity, chunk_size=settings.chunk_size)
                try:
                    yield engine
                finally:
                    engine._retire()
        return
    with optional_dependency(backend.kind, "sqlalchemy"):
        from ..storage.sql import database, install, writer

    db = database(backend.url.get_secret_value(), ca_file=backend.ca_file)
    try:
        if db.dialect.name != backend.kind:
            raise ValueError("database URL does not match configured backend")
        if initialize:
            await install(db)
        async with writer(
            model,
            db,
            backend.partition,
            capacity=settings.capacity,
            retention=settings.retention,
            chunk_size=settings.chunk_size,
            snapshot_limit=backend.snapshot_limit,
            snapshot_bytes=backend.snapshot_bytes,
            wait=wait,
        ) as owner:
            yield owner
    finally:
        await db.dispose()
