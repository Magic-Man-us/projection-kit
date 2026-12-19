"""Autonomous Python subscriptions. One task owns HTTP and one worker owns SQLite."""

import asyncio
import json
from collections.abc import AsyncGenerator, Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import AsyncExitStack, ExitStack, contextmanager, suppress
from contextvars import copy_context
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from threading import Condition
from time import perf_counter
from typing import Literal, Self
from uuid import uuid4

from pydantic import BaseModel, JsonValue, RootModel, TypeAdapter, ValidationError, field_validator

from ._defaults import valid_duration
from ._recovery.protocol import Answer
from ._sync import finish
from ._sync.identity import identity_hash
from .catalog import Catalog, _IndexPaths, _validate_paths
from .client import Destination, ReplicaGroup, _destination, _query_data
from .errors import ProjectionError, ReplayError, WorkspaceUnavailable, _optional
from .models import Contract, Key, Row, _require_model
from .observability.signals import _duration, telemetry
from .plans import DatasetPlan
from .query import (
    View,
    _apply_indexes,
    _index_paths,
    _index_plan,
    _read,
    _SharedRows,
    explain,
    read,
)
from .replica import Replica
from .storage import _ownership
from .timing import _DEFAULT_STREAM, StreamSettings
from .wire import MAX_SUBSCRIPTIONS, ProjectedError, _validate_channel_name

with _optional("client", "httpx", "httpx_sse"):
    import httpx
    from httpx_sse import aconnect_sse

__all__ = ["LocalRepository", "ProjectionClient", "WorkspaceIdentity"]

type Status = Literal["connecting", "ready", "offline", "denied", "failed", "closed"]
_TERMINAL = frozenset({"closed", "failed", "denied"})


def _retryable_response(response: httpx.Response) -> bool:
    return response.status_code == 429 or response.is_server_error


# Each client already serializes its own SQLite work. Also limit simultaneous
# full snapshot verification and large reads across clients in this process.
_BULK_ROWS = 1_000


class _BulkReads:
    """Process-wide slots shared across workspace threads and event loops."""

    def __init__(self, capacity: int) -> None:
        self.changed = Condition()
        self.available = capacity

    @contextmanager
    def slot(self, withdrawn: Callable[[], bool]) -> Iterator[None]:
        """Only a worker that acquired a slot may release it, after SQLite returns."""
        with self.changed:
            self.changed.wait_for(lambda: withdrawn() or self.available > 0)
            if withdrawn():
                raise WorkspaceUnavailable("bulk operation withdrawn before admission")
            self.available -= 1
        try:
            yield
        finally:
            with self.changed:
                self.available += 1
                self.changed.notify()


_bulk_reads = _BulkReads(4)

_catalogs = TypeAdapter(dict[str, Catalog])
_views = TypeAdapter(View)


@dataclass
class _Channel:
    path: str
    model: type[BaseModel]
    open: Callable[[ExitStack], Destination]
    indexes: _IndexPaths
    configure: Callable[[dict[str, str]], None]
    status: Status = "connecting"
    catalog: Catalog | None = None
    seq: int | None = None
    interruptions: int = 0
    changed: asyncio.Event = field(default_factory=asyncio.Event)


class LocalRepository[T: BaseModel]:
    """Read confirmed rows through the handle returned by ProjectionClient.subscribe.

    A transient outage can leave earlier data readable. Pass require_ready=True
    to get or read when the result must come from an uninterrupted subscription.

    Args:
        client: Owning workspace. Register with subscribe() to create this handle.
        name: Registered channel identifier.
        path: Private SQLite path derived from identity.
        model: Local row payload model.
        query: Frozen wire selection.
        indexes: Paths or LocalIndex definitions to install after catalog validation.
    """

    def __init__(
        self,
        client: "ProjectionClient",
        name: str,
        path: str,
        model: type[T],
        query: RootModel[JsonValue],
        indexes: _IndexPaths,
    ):
        self._client = client
        self._replica: Replica[T]
        self._watch_reads: dict[tuple[asyncio.Event, bytes], _SharedRows] = {}

        def bind(stack: ExitStack) -> Destination:
            self._replica = stack.enter_context(Replica(model, path))
            install = partial(_bulk_reads.slot, lambda: self.status in _TERMINAL)
            return _destination(name, query, self._replica, install)

        self._channel = _Channel(
            path, model, bind, indexes, lambda plan: _apply_indexes(self._replica, plan)
        )

    @property
    def status(self) -> Status:
        """Check whether the local view can serve reads.

        A connecting subscription is waiting for confirmation. A ready one can
        serve live reads. Offline subscriptions retry automatically and can retain
        confirmed rows. Denied, failed and closed subscriptions are terminal."""
        return self._channel.status

    @property
    def catalog(self) -> Catalog | None:
        """Return the active query field catalog, or None while unavailable."""
        return self._channel.catalog

    @property
    def sequence(self) -> int | None:
        """Last confirmed projection sequence, or None before confirmation or after shutdown.

        This position can advance even when a local filter hides the changed rows."""
        return self._channel.seq

    async def wait_for_change(self) -> None:
        """Await the next commit or status transition. Recheck state after waking.

        Raises:
            WorkspaceUnavailable: The subscription is already denied, failed or closed.
        """
        if self.status in _TERMINAL:
            raise WorkspaceUnavailable("inactive subscription")
        await self._channel.changed.wait()

    async def _local[R](self, query: Callable[[Replica[T], Catalog], R], require_ready: bool) -> R:
        channel = self._channel
        catalog = channel.catalog
        if catalog is None or (require_ready and channel.status != "ready"):
            raise WorkspaceUnavailable("replica is unavailable")
        interruptions = channel.interruptions
        result = await self._client._call(query, self._replica, catalog)
        if channel.catalog is None or (require_ready and channel.interruptions != interruptions):
            raise WorkspaceUnavailable("subscription interrupted during read")
        if channel.catalog is not catalog:
            if require_ready:
                raise WorkspaceUnavailable("subscription replaced during read")
            raise ReplayError("subscription changed during read")
        return result

    async def explain(self, view: View) -> tuple[str, ...]:
        """Inspect the local query plan on the workspace worker.

        Args:
            view: Local filter, ordering and page to inspect.

        Returns:
            SQLite plan details without rows or bound values.

        Raises:
            WorkspaceUnavailable: No confirmed replica is available.
            ValueError: The view violates the catalog.
        """
        return await self._local(lambda replica, catalog: explain(replica, catalog, view), False)

    async def get(self, key: str, *, require_ready: bool = False) -> Row[T] | None:
        """Look up one local record without a network request.

        Args:
            key: Stable record ID.
            require_ready: Reject offline or interrupted reads when True. The default
                allows previously confirmed data during a temporary outage.

        Returns:
            The confirmed row, or None if absent from this subscription.
            A local View filter passed to read() does not restrict get().

        Raises:
            WorkspaceUnavailable: The subscription cannot satisfy the readiness policy.
            ReplayError: The catalog changed during an offline-capable read. Retry
                against the new catalog after checking readiness.
        """
        return await self._local(lambda replica, _: replica.get(key), require_ready)

    async def read(
        self, view: View | None = None, *, require_ready: bool = False
    ) -> tuple[Row[T], ...]:
        """Read one page from the committed local replica.

        Up to four workspace reads requesting more than 1,000 rows can build
        results concurrently per process. Smaller pages bypass that limit.
        Cancellation or subscription shutdown withdraws queued reads before SQL runs.
        An admitted read holds its slot until SQLite finishes.

        Args:
            view: Local filter, ordering and pagination. Omit for the first 100
                records in ascending key order.
            require_ready: Reject offline or interrupted reads when True. The default
                allows previously confirmed data during a temporary outage.

        Returns:
            A tuple of matching rows, empty if the page has no records.

        Raises:
            WorkspaceUnavailable: The subscription cannot satisfy the readiness policy.
            ReplayError: The catalog changed during an offline-capable read. Retry
                against the new catalog after checking readiness.
            ValueError: The view uses an unsupported field or operation.
        """
        page = view or View()

        if page.limit <= _BULK_ROWS:
            return await self._local(
                lambda replica, catalog: read(replica, catalog, page), require_ready
            )

        slots = _bulk_reads
        cancelled = False

        def materialize(replica: Replica[T], catalog: Catalog) -> tuple[Row[T], ...]:
            with slots.slot(lambda: cancelled or self.status in _TERMINAL):
                return read(replica, catalog, page)

        try:
            return await self._local(materialize, require_ready)
        except asyncio.CancelledError:
            with slots.changed:
                cancelled = True
                slots.changed.notify_all()
            raise

    async def _watch_page(
        self, page: View, changed: asyncio.Event, token: bytes
    ) -> tuple[Row[T], ...]:
        """Group only overlapping reads. A repair rotates the event even at the same sequence.

        Each caller keeps its own worker turn and readiness checks. The first caller
        to finish (or cancel) retires the group before yielding to a slow consumer.
        """
        key = (changed, token)
        shared = self._watch_reads.setdefault(key, _SharedRows())

        def load(replica: Replica[T], catalog: Catalog) -> tuple[Row[T], ...]:
            # A commit may have run between two waiters on the worker.
            return _read(
                replica, catalog, page, shared if self._channel.changed is changed else None
            )

        try:
            return await self._local(load, True)
        finally:
            if self._watch_reads.get(key) is shared:
                del self._watch_reads[key]

    async def watch(self, view: View | None = None) -> AsyncGenerator[tuple[Row[T], ...]]:
        """Read the current page and refresh it when the subscription changes.

        Args:
            view: Local filter, ordering and pagination. Omit for the default page.

        Yields:
            The current page immediately, then refreshed pages, including empty
            ones. Overlapping watches of the same page of up to 1,000 rows can share
            a query with independent row models. Several commits can produce a single refresh.
            Use aclosing() when leaving the loop early.

        Raises:
            WorkspaceUnavailable: Readiness was lost. Wait for recovery and start
                a new watch.
        """
        channel = self._channel
        interruptions = channel.interruptions
        page = view or View()
        # Python equality conflates booleans and numbers in filter operands.
        token = _views.dump_json(page) if page.limit <= _BULK_ROWS else None
        while channel.interruptions == interruptions:
            # Capture the wakeup before reading. Changes during the read or while
            # the consumer is paused then trigger one fresh read on resumption.
            changed = channel.changed
            if token is None:
                yield await self.read(page, require_ready=True)
            else:
                yield await self._watch_page(page, changed, token)
            await changed.wait()
        raise WorkspaceUnavailable("subscription interrupted during watch")


class WorkspaceIdentity(Contract):
    """Partition local data across hosts, users and contract changes.

    Args:
        environment: Deployment name such as production or sandbox.
        tenant: Organization or account owning the subscription.
        principal: Stable authenticated user or service ID. Keep credentials separate.
        policy_version: Change when permissions change.
        schema_version: Change when stored data becomes incompatible.
    """

    environment: Key
    tenant: Key
    principal: Key
    policy_version: Key
    schema_version: Key

    @field_validator("*")
    @classmethod
    def nonblank(cls, value: str) -> str:
        """Reject whitespace-only identity components.

        Args:
            value: Identity component to preserve exactly as supplied.

        Returns:
            The original component, including any surrounding whitespace.

        Raises:
            ValueError: The component contains only whitespace.
        """
        if not value.strip():
            raise ValueError("identity components cannot be blank")
        return value


class ProjectionClient:
    """Synchronize named subscriptions over one stream into local SQLite files.

    Connect to create_multiplex_app, including for a single named channel.
    Register subscriptions before entering async with. Enter once per identity
    and share the returned repositories. Call wait_until_ready inside the
    context before reading. Normal exit retains files for the next session.

    Args:
        url: Full HTTPS sync endpoint without credentials or query parameters.
            Loopback also accepts HTTP. Keep this URL stable across restarts.
            Changing the host, port or path selects a different replica.
        directory: Local directory for persistent replica databases.
        identity: WorkspaceIdentity or a stable partition string covering the
            environment, tenant, principal, policy and schema.
        http_factory: Host callback creating a dedicated authenticated HTTPX
            async client. The workspace opens and closes it.
        plan: Optional shared dataset settings. Only enabled names can be
            registered and their local indexes come from the plan.
        timing: Idle read, repair and retry budgets in seconds. Match the server heartbeat.

    Raises:
        ValueError: The identity is blank or the endpoint is invalid.
        RuntimeError: Context entry has no subscriptions or the client was already used.
        WriterUnavailable: Another owner holds a replica lock during startup.
    """

    def __init__(
        self,
        url: str,
        *,
        directory: Path,
        identity: str | WorkspaceIdentity,
        http_factory: Callable[[], httpx.AsyncClient],
        plan: DatasetPlan | None = None,
        timing: StreamSettings = _DEFAULT_STREAM,
    ):
        """Validate endpoint and identity before opening files or creating a client."""
        parsed = httpx.URL(url)
        if (
            (isinstance(identity, str) and not identity.strip())
            or not parsed.host
            or parsed.userinfo
            or parsed.query
        ):
            raise ValueError("use a stable identity and a credential-free endpoint")
        if parsed.scheme != "https" and not (
            parsed.scheme == "http" and parsed.host in {"127.0.0.1", "localhost", "::1"}
        ):
            raise ValueError("use HTTPS outside loopback")
        self._url = url
        self._identity = identity if isinstance(identity, str) else identity.model_dump(mode="json")
        self._directory = directory
        self._http_factory = http_factory
        self._timing = timing
        self._configured = None if plan is None else plan.active
        self._channels: dict[str, _Channel] = {}
        self._targets: dict[str, Destination] = {}
        self._changed = asyncio.Event()
        self._stack = AsyncExitStack()
        self._gate = asyncio.Lock()
        self._pool: ThreadPoolExecutor
        self._task: asyncio.Task[httpx.AsyncClient | None] | None = None
        self._cleanup: asyncio.Task[None] | None = None
        self._closing: asyncio.Task[None] | None = None
        self._logout = False
        self._cleared = False
        self._started = False
        self._ready_started: float | None = None
        self._delay = self._timing.retry_initial
        self._error: Exception | None = None
        self._reset: set[str] = set()
        self._snapshot: str | None = None

    def subscribe[T: BaseModel](
        self, name: str, model: type[T], query: BaseModel, *, indexes: _IndexPaths = ()
    ) -> LocalRepository[T]:
        """Register a dataset before entering the client context.

        To resume, reuse the directory, endpoint URL, workspace identity,
        channel name, fully qualified model class (including module) and serialized query.
        Moving the model or changing the port selects a new file. Rotating
        credentials for the same identity does not change this selection.

        Args:
            name: Unique projection name matching the server channel.
            model: Pydantic class for each returned row's value. Its serialized
                fields must support the server's query catalog.
            query: Server request model copied at registration. Use a View later
                to filter the synchronized rows locally.
            indexes: Local paths or LocalIndex definitions, e.g. ("owner.id",).
                Omit with a plan. A bare string is invalid.

        Returns:
            A LocalRepository bound to this client. Registration performs no I/O.
            Enter the client and wait for readiness before using the handle.
            Share it across views of the same dataset and identity.

        Raises:
            TypeError: The row model must be a concrete Pydantic class.
            ValueError: Registration is late, the name is invalid or duplicated,
                index paths are malformed or repeated, the query cannot round-trip
                through JSON, or the limit of 32 subscriptions has been reached.
                With a plan, enable the dataset and declare indexes there.
        """
        if self._started:
            raise ValueError("register subscriptions before entering the client context")
        _require_model(model)
        _validate_channel_name(name)
        if name in self._channels:
            raise ValueError(f"duplicate subscription {name!r}. Share the existing handle")
        if len(self._channels) >= MAX_SUBSCRIPTIONS:
            raise ValueError(f"at most {MAX_SUBSCRIPTIONS} subscriptions per client")
        if self._configured is not None:
            if name not in self._configured:
                raise ValueError(f"unknown or disabled projection {name!r}")
            if indexes:
                raise ValueError("configure indexes in the plan or subscribe, not both")
            indexes = self._configured[name].indexes
        else:
            indexes = _index_paths.validate_python(indexes)
        if indexes:
            _validate_paths(model, indexes)
        frozen = _query_data(query)
        key = json.dumps(
            [
                self._url,
                self._identity,
                name,
                model.__module__,
                model.__qualname__,
                frozen.root,
            ],
            sort_keys=True,
        )
        path = self._directory / (identity_hash(key) + ".sqlite3")
        repo = LocalRepository(self, name, str(path), model, frozen, indexes)
        self._channels[name] = repo._channel
        return repo

    async def _call[**P, R](self, fn: Callable[P, R], *args: P.args, **kwargs: P.kwargs) -> R:
        async with self._gate:
            return await asyncio.get_running_loop().run_in_executor(
                self._pool, copy_context().run, lambda: fn(*args, **kwargs)
            )

    async def __aenter__(self) -> Self:
        """Lock the registered replicas and start the shared stream.

        Returns:
            This client. Await wait_until_ready() inside the context before reading.

        Raises:
            RuntimeError: No subscriptions were registered or the client was reused.
            WriterUnavailable: Another owner holds a replica lock.
            StorageError: A lock or replica could not be opened.
            asyncio.CancelledError: Entry was cancelled or shutdown won the startup race.
        """
        if self._started or not self._channels:
            raise RuntimeError("enter a configured client exactly once")
        self._started = True
        self._ready_started = perf_counter()
        opening = asyncio.create_task(self._open(), name="projection:open")
        self._task = opening
        try:
            http = await opening
            # Close can win after acquisition but before this task resumes.
            if self._task is not opening or self._closing is not None:
                raise asyncio.CancelledError
            stream = asyncio.create_task(self._run(http), name="projection:workspace")
            self._task = stream
            stream.add_done_callback(self._stream_stopped)
            return self
        except BaseException:
            await self.close()
            raise

    async def _open(self) -> httpx.AsyncClient:
        """Open every replica on one worker before starting HTTP delivery.

        Take all file locks before opening any replica. Stack order must close
        HTTP first, finish pending erasure next and release files on their owning
        worker before stopping it. A separate task isolates startup cancellation.
        """
        self._pool = self._stack.enter_context(
            ThreadPoolExecutor(1, thread_name_prefix="projection")
        )
        await self._call(self._directory.mkdir, mode=0o700, parents=True, exist_ok=True)
        files = ExitStack()
        self._stack.push_async_callback(self._call, files.close)

        def open_files() -> dict[str, Destination]:
            # Acquire every lock before opening replicas. The same worker
            # closes all handles in reverse order, even after partial startup.
            for channel in self._channels.values():
                files.enter_context(_ownership(Path(channel.path).resolve()))
            return {name: channel.open(files) for name, channel in self._channels.items()}

        self._targets = await self._call(open_files)
        self._stack.push_async_callback(self._finish_replicas)
        return await self._stack.enter_async_context(self._http_factory())

    async def __aexit__(self, *exc: object) -> None:
        """Join the stream and release HTTP and SQLite resources.

        Call close(clear=True) before exit for logout. Ordinary exit preserves
        committed rows and signed receipts for the next client.

        Args:
            *exc: Exception details from async with. Body errors propagate.

        Raises:
            StorageError: Replica cleanup failed.
            asyncio.CancelledError: The caller was cancelled during cleanup.
        """
        await self.close()

    async def close(self, *, clear: bool = False) -> None:
        """Stop the stream and close local resources.

        Reads and watches stop before transport cleanup. Concurrent calls join
        cleanup even under repeated cancellation. Logout can
        upgrade a normal close until replica cleanup begins. Closing during
        startup cancels entry. Inside a stream hook, close requests shutdown
        and raises CancelledError to unwind delivery. The context owner waits
        for cleanup and receives any storage error.

        Args:
            clear: Erase replica contents before closing. Call with True on logout
                while the client context is still active.

        Raises:
            ProjectionError: A requested erase arrived too late to clear the files.
            StorageError: A registered replica could not be cleared.
            asyncio.CancelledError: A stream hook requested shutdown, or the
                caller was cancelled while waiting for cleanup.
        """
        task = self._task
        if task is not None:
            # Publish intent before an eager task factory can run cleanup.
            self._logout |= clear
            current = asyncio.current_task()
            if self._closing is None:
                # Invalidate reads and wake watches before transport cleanup can block.
                for name in self._channels:
                    self._state(name, "closed")
                if current is not task:
                    task.cancel()
                self._closing = asyncio.create_task(self._shutdown(task))
            if current is task:
                # A response hook runs inside the task shutdown must join.
                # Unwind the stream. Its context owner observes cleanup errors.
                raise asyncio.CancelledError
            if current is self._closing:
                return
            closing = self._closing
            try:
                await finish(closing)
            finally:
                if closing.done():
                    self._task = self._closing = None
        if clear and not self._cleared:
            raise ProjectionError("clear=True requires an active workspace before replica cleanup")

    async def _shutdown(self, task: asyncio.Task[httpx.AsyncClient | None]) -> None:
        """Join startup or delivery before unwinding the same resource stack."""
        try:
            with suppress(asyncio.CancelledError):
                await task
        finally:
            await self._stack.aclose()

    async def _finish_replicas(self) -> None:
        """Honor logout at the last point where the worker still owns every file."""
        if self._logout:
            await self._clear(self._targets)
            self._cleared = True
        elif self._cleanup is not None:
            # A denial can end the background session before its error is observed.
            await self._cleanup

    async def _clear(self, targets: dict[str, Destination]) -> None:
        """Attempt every denied replica before releasing the worker.

        Shutdown may race with denial. Keep the cleanup task reachable until it
        succeeds so the closing context can still observe a storage failure.
        """

        def clear_all() -> None:
            # Attempt every independent SQLite transaction even if one fails.
            with ExitStack() as files:
                for target in reversed(targets.values()):
                    files.callback(target.clear)

        self._cleanup = asyncio.create_task(self._call(clear_all))
        await finish(self._cleanup)
        self._cleanup = None

    def _state(self, name: str, status: Status) -> None:
        """Invalidate interrupted reads before waking watchers and bulk readers.

        Only a transient offline state may retain a previously confirmed view.
        Closed handles never become readable again, even on late callbacks.
        """
        channel = self._channels[name]
        if channel.status == "closed" or (channel.status == status and status != "ready"):
            return
        if channel.status == "ready" and status != "ready":
            channel.interruptions += 1
        channel.status = status
        if status in _TERMINAL:
            # Wake queued installs and reads even when all slots are held elsewhere.
            with _bulk_reads.changed:
                _bulk_reads.changed.notify_all()
        if status in _TERMINAL or status == "connecting":
            channel.catalog = None
            channel.seq = None
        channel.changed.set()
        channel.changed = asyncio.Event()
        self._changed.set()

    async def wait_until_ready(self, seconds: float = 30) -> None:
        """Wait for every subscription to confirm a complete signed update.

        Args:
            seconds: Finite timeout across all subscriptions (default 30).
                Zero checks the current state without waiting.

        Raises:
            ValueError: The timeout is negative, nonfinite or a boolean.
            TimeoutError: A channel is still pending. Synchronization continues
                while the client remains open. Call again to wait longer.
            ProjectionError: The client is inactive or a subscription cannot continue.
                Check each repository's status and the chained exception. For HTTP 422
                compare the named request schema and FastAPI dependency parameters
                in /openapi.json before reopening the client.
        """
        if isinstance(seconds, bool) or (seconds != 0 and not valid_duration(seconds)):
            raise ValueError("seconds must be finite and nonnegative")
        with _duration("readiness_wait"):
            async with asyncio.timeout(seconds):
                while True:
                    self._changed.clear()
                    states = {c.status for c in self._channels.values()}
                    if self._task is None or self._closing is not None or states & _TERMINAL:
                        failed = ", ".join(
                            f"{name} ({c.status})"
                            for name, c in self._channels.items()
                            if c.status in _TERMINAL
                        )
                        message = f"subscription unavailable: {failed or 'client inactive'}"
                        error = self._error
                        if (
                            isinstance(error, httpx.HTTPStatusError)
                            and error.response.status_code == 422
                            and error.request.extensions.get("projection_kit.sync")
                        ):
                            message += (
                                ". HTTP 422 on sync. Check subscriptions, selection fields and "
                                "dependency parameters in /openapi.json. For FastAPI request "
                                "access, annotate identify(request: Request)."
                            )
                        raise ProjectionError(message) from error
                    if states == {"ready"}:
                        return
                    await self._changed.wait()

    def _active(self) -> dict[str, Destination]:
        return {n: d for n, d in self._targets.items() if self._channels[n].status not in _TERMINAL}

    async def _run(self, http: httpx.AsyncClient) -> None:
        """Reconnect surviving channels from their last committed receipts.

        A response hook may raise before the stream opens. Only a matching
        sync marker permits that rejection to clear a subscription. Save terminal
        failures for wait_until_ready and let the completion callback wake readers.
        """
        try:
            active = self._targets
            group = ReplicaGroup(*active.values())
            while True:
                rid = uuid4().hex
                try:
                    if rejected := await self._stream(http, group, active, rid):
                        self._error = ValueError(f"row does not match the model for {rejected}")
                        self._state(rejected, "failed")
                except httpx.TransportError:
                    pass
                except httpx.HTTPStatusError as exc:
                    # A host response hook may raise before the SSE context opens.
                    # A separate request (e.g. credential renewal) has no sync marker.
                    if exc.request.extensions.get("projection_kit.sync") == rid:
                        await self._accepted(exc.response, rid, active)
                    elif not _retryable_response(exc.response):
                        raise
                remaining = self._active()
                if not remaining:
                    return
                # request() resets receipts and negotiation state. Rebuild the
                # typed validators only when a subscription has retired.
                if remaining.keys() != active.keys():
                    active = remaining
                    group = ReplicaGroup(*active.values())
                for name in active:
                    self._state(name, "offline")
                await asyncio.sleep(self._delay)
                self._delay = self._timing.next_delay(self._delay)
        except Exception as exc:
            self._error = exc

    def _stream_stopped(self, task: asyncio.Task[None]) -> None:
        """A task cancelled before its first turn never enters a coroutine finally block."""
        if self._task is task:
            for name in self._active():
                self._state(name, "failed")

    async def _stream(
        self,
        http: httpx.AsyncClient,
        group: ReplicaGroup,
        targets: dict[str, Destination],
        rid: str,
    ) -> str | None:
        """Consume one stream and return the name of any incompatible row model.

        Validate the full catalog before applying events. A staged snapshot
        cannot make a channel ready. Configure its indexes only after a complete
        commit and before waking readers. A rejected patch requests a snapshot
        on the next connection without discarding other channels' receipts.
        """
        body = await self._call(group.request, rid, include_catalog=True, retry_channels=True)
        headers = {
            "Content-Type": "application/json",
            "X-Projection-Repair": "py-v1",
            "X-Projection-Refine": "v1",
            "X-Projection-Timing": "v1",
        }
        if self._snapshot is not None:
            headers["X-Projection-Snapshot"] = self._snapshot.encode().hex()
        # Only the stream needs a read window longer than the maximum heartbeat.
        timeout = httpx.Timeout(http.timeout)
        timeout.read = self._timing.read_timeout
        async with aconnect_sse(
            http,
            "POST",
            self._url,
            headers=headers.copy(),  # httpx-sse adds stream-only headers in place.
            content=body,
            extensions={"projection_kit.sync": rid},
            follow_redirects=False,
            timeout=timeout,
        ) as source:
            if not await self._accepted(source.response, rid, targets):
                return None
            events = source.aiter_sse()
            first = await anext(events, None)
            if first is None:
                return None
            if first.event != "catalog":
                raise ReplayError("missing catalog")
            catalogs = _catalogs.validate_json(first.data)
            if catalogs.keys() != targets.keys():
                raise ReplayError("catalog does not match subscriptions")
            plans = self._index_plans(catalogs)
            if len(plans) != len(targets):
                return None

            async for event in events:
                if event.event == "repair_offer":
                    answer = await self._call(group._answer, event.data)
                    await self._reply(http, headers, answer)
                    continue
                if event.event == "repair_patch":
                    if reset := await self._call(group._patch, event.data):
                        self._snapshot = reset
                        return None
                else:
                    try:
                        failure = await self._call(group.apply, event.event, event.data)
                    except ValidationError:
                        if event.event != "projection":
                            raise
                        return await self._call(group._rejected_projection, event.data)
                    if failure is not None:
                        self._failed(failure)
                        continue
                if group.last_commit is not None:
                    name, cursor = group.last_commit
                    # Build indexes only after the first complete commit. An
                    # empty plan removes old indexes and is distinct from None.
                    if (indexes := plans.pop(name, None)) is not None:
                        with _duration("workspace_indexes"):
                            await self._call(self._channels[name].configure, indexes)
                    self._confirm(
                        name, cursor.seq, catalogs[name], repaired=event.event == "repair_patch"
                    )
        return None

    async def _reply(
        self, http: httpx.AsyncClient, headers: dict[str, str], answer: Answer
    ) -> None:
        """Send one bounded repair answer without interrupting a fallback snapshot."""
        # A lost answer times out to a snapshot on the original stream.
        try:
            async with asyncio.timeout(self._timing.repair_timeout):
                await http.post(
                    self._url,
                    content=answer.model_dump_json(),
                    headers=headers,
                    extensions={"projection_kit.repair": answer.nonce},
                    follow_redirects=False,
                )
        except (httpx.TransportError, TimeoutError):
            pass
        except httpx.HTTPStatusError as exc:
            # A late reply has already lost its slot. Keep reading the
            # snapshot. Never mask an error from a credential request.
            if (
                exc.response.status_code != 409
                or exc.request.extensions.get("projection_kit.repair") != answer.nonce
            ):
                raise

    def _index_plans(self, catalogs: dict[str, Catalog]) -> dict[str, dict[str, str] | None]:
        """Check local models and indexes before any sibling reports ready."""
        plans: dict[str, dict[str, str] | None] = {}
        for name, catalog in catalogs.items():
            try:
                channel = self._channels[name]
                if channel.catalog == catalog:
                    plans[name] = None
                    continue
                catalog.validate_model(channel.model)
                plans[name] = _index_plan(catalog, channel.indexes)
            except ValueError as exc:
                self._error = exc
                self._state(name, "failed")
        return plans

    async def _accepted(
        self, response: httpx.Response, rid: str, targets: dict[str, Destination]
    ) -> bool:
        """Decide whether the caller may consume the SSE body.

        Narrow a denial only when the envelope identifies this request and an
        active channel. Permit one cursor reset per channel until a confirmed
        update clears it. Return False to rebuild the next request.
        """
        if response.status_code in (401, 403):
            denied = targets
            try:
                refusal = ProjectedError.model_validate_json(await response.aread())
            except (ValidationError, httpx.HTTPError, httpx.StreamError):
                pass  # An unreadable denial cannot be narrowed to a single channel.
            else:
                if refusal.request_id == rid and refusal.projection in targets:
                    denied = {refusal.projection: targets[refusal.projection]}
            for name in denied:
                self._state(name, "denied")
            await self._clear(denied)
            return False
        if response.status_code == 409:
            error = ProjectedError.model_validate_json(await response.aread())
            if (
                error.request_id != rid
                or error.code != "invalid_cursor"
                or error.projection not in targets
                or error.projection in self._reset
            ):
                raise ReplayError("unexpected cursor rejection")
            self._reset.add(error.projection)
            self._state(error.projection, "connecting")
            await self._call(targets[error.projection].clear)
            return False
        if _retryable_response(response):
            return False
        response.raise_for_status()
        return True

    def _failed(self, failure: ProjectedError) -> None:
        if failure.retryable and failure.code == "unavailable":
            self._state(failure.projection, "offline")
        elif failure.code in ("unauthorized", "access_changed"):
            self._state(failure.projection, "denied")
        else:
            self._state(failure.projection, "failed")

    def _confirm(self, name: str, seq: int, catalog: Catalog, *, repaired: bool) -> None:
        """Publish committed progress. A repair can change rows at the same sequence."""
        if self._snapshot == name:
            self._snapshot = None
        channel = self._channels[name]
        if channel.status == "closed":
            return
        if channel.status == "ready" and channel.seq == seq and not repaired:
            return
        self._reset.discard(name)
        channel.seq = seq
        channel.catalog = catalog
        self._state(name, "ready")
        if self._ready_started is not None and all(
            c.status == "ready" for c in self._channels.values()
        ):
            telemetry().seconds("workspace_ready", perf_counter() - self._ready_started)
            self._ready_started = None
        self._delay = self._timing.retry_initial
