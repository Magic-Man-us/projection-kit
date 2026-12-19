"""One configuration boundary. Local deployments never import a network driver."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import ExitStack, asynccontextmanager
from pathlib import Path
from typing import Annotated, Literal

from pydantic import BaseModel, Field, PositiveInt, SecretStr

from . import _defaults
from .engine import Engine, SnapshotProjection
from .errors import WriterUnavailable, _optional
from .models import Contract, Key, _require_model
from .polling import Poller, PollSettings, RetryDelay, Source
from .storage import _ownership

__all__ = ["SQLite", "Server", "Settings", "open_projection"]


class SQLite(Contract):
    """Store one projection in SQLite on the writer host.

    Args:
        kind: Backend discriminator. Leave at "sqlite".
        path: Database filename to reopen across restarts. The default ":memory:"
            discards all rows and replay history when the context exits.
    """

    kind: Literal["sqlite"] = "sqlite"
    path: Key = ":memory:"


class Server(Contract):
    """Keep a projection and its replay history in a shared SQL database.

    Args:
        kind: "postgresql" or "mysql", matching the URL driver.
        url: Direct writer URL using postgresql+psycopg or mysql+asyncmy.
        partition: Stable name isolating this dataset and its writer lock.
        ca_file: Optional path to a CA bundle for server verification. Omit to use driver defaults.
        snapshot_limit: Maximum concurrent SQL snapshot builds per writer (default 8).
        snapshot_bytes: Maximum bytes per temporary snapshot file (default 256 MiB).
            At most snapshot_limit + 1 files can coexist per writer.
    """

    kind: Literal["postgresql", "mysql"]
    url: SecretStr
    partition: Key
    ca_file: Key | None = None
    snapshot_limit: PositiveInt = _defaults.SNAPSHOT_LIMIT
    snapshot_bytes: PositiveInt = _defaults.SNAPSHOT_BYTES


class _WriterOptions(Contract):
    """Writer controls that may safely be shared separately from storage credentials."""

    polling: PollSettings = PollSettings()
    capacity: PositiveInt = _defaults.CAPACITY
    retention: PositiveInt = _defaults.RETENTION
    chunk_size: PositiveInt = _defaults.CHUNK_SIZE


class Settings(_WriterOptions):
    """Configure storage, polling and replay for one open_projection context.

    Args:
        backend: SQLite for local storage or Server for a shared database.
        polling: Request spacing and window policy for a supplied source.
            Defaults to PollSettings with a one-second minimum request interval.
        capacity: Recent changes held in memory for fast replay (default 1,024).
        retention: Journal history in changes (default 20,000). Pruning history
            leaves current rows intact. Older readers may need a snapshot.
        chunk_size: Maximum rows per snapshot chunk (default 100).
    """

    backend: Annotated[SQLite | Server, Field(discriminator="kind")]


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
    _require_model(model)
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
        from .journal import Journal

        path = (
            None
            if backend.path == ":memory:"
            else await asyncio.to_thread(Path(backend.path).resolve)
        )
        with ExitStack() as stack:
            while True:
                try:
                    stack.enter_context(_ownership(path))
                    break
                except WriterUnavailable:
                    if not wait:
                        raise
                    await asyncio.sleep(_defaults.OWNER_RETRY_SECONDS)
            with Journal(model, backend.path, settings.retention) as journal:
                engine = Engine(journal, settings.capacity, chunk_size=settings.chunk_size)
                try:
                    yield engine
                finally:
                    engine._retire()
        return
    with _optional(backend.kind, "sqlalchemy"):
        from .sql import database, install, writer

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
