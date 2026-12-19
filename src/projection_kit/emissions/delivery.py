"""Versioned, selected current-state changes for async application callbacks."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine
from contextlib import asynccontextmanager
from dataclasses import dataclass
from importlib.util import find_spec
from typing import TYPE_CHECKING, Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, create_model
from pydantic.fields import FieldInfo

from ..contracts.adapters import project_value
from ..contracts.errors import ReplayError
from ..contracts.identity import same_value
from ..contracts.models import Cursor, Frame, require_model
from ..destinations.delivery import ManagedDestination
from .events import Publish, _event, _selection

if TYPE_CHECKING or find_spec("sqlalchemy") is not None:
    from sqlalchemy import Table
    from sqlalchemy.ext.asyncio import AsyncEngine

if TYPE_CHECKING:
    from ..destinations.postgresql import PostgreSQLDestination
    from .outbox import Outbox

__all__ = ["EmissionDestination", "EmissionStatus", "PostgreSQLDelivery"]


@dataclass(frozen=True, slots=True, kw_only=True)
class PostgreSQLDelivery:
    """Configure a dedicated PostgreSQL report and sender. Install the postgresql extra.

    Args:
        engine: Host-owned async PostgreSQL engine, kept open for the entire delivery.
        table: Schema-qualified report table with one text primary key.
        destination: Stable queue name unique in that schema. Use one owner per report.
    """

    engine: "AsyncEngine"
    table: "Table"
    destination: str


class EmissionStatus(BaseModel, frozen=True, extra="forbid"):
    """Observe delivery progress without returning payloads.

    Args:
        projection: Configured view name.
        delivery: Direct memory or durable PostgreSQL.
        state: Lifecycle state of this instance.
        pending: Unacknowledged outbox keys or the current uncertain direct attempt.
        retrying: Keys with a persisted backoff, including due retries.
        last_acknowledged_id: Most recent successful acknowledgement, not a watermark.
        checkpoint: Last resumable position, or None when a rebuild is needed.
    """

    projection: str
    delivery: Literal["direct", "durable"]
    state: Literal["idle", "running", "failed"]
    pending: int
    retrying: int
    last_acknowledged_id: int | None
    checkpoint: Cursor | None


class EmissionDestination[T: BaseModel](ManagedDestination):
    """Send direct or durable patches through deliver(), with one worker per authorized view.

    Args:
        model: Strict selection of matching row attributes. Give multi-field models
            defaults so a patch can omit unchanged values.
        publish: Awaited callback receiving Emission[T]. Return None after acceptance.
            Bound network time in the callback. Failures propagate to deliver().
        projection: Stable view name, defaulting to the report table or selection model.
        delivery: PostgreSQL settings for durable staging. Omit for direct callbacks.
        transform: Pure mapping of an authorized source value to a complete selection.

    Raises:
        TypeError: The selection is not a concrete Pydantic model.
        ValueError: The selection is empty, excluded or cannot represent sparse changes.
    """

    def __init__(
        self,
        *,
        model: type[T],
        publish: Publish[T],
        projection: str | None = None,
        delivery: PostgreSQLDelivery | None = None,
        transform: Callable[[Any], T] | None = None,
    ) -> None:
        _selection(model)
        if not callable(publish) or (transform is not None and not callable(transform)):
            raise TypeError("publish and transform must be callable")
        default_name = str(delivery.table.name) if delivery else model.__name__
        self._projection = default_name if projection is None else projection
        if not isinstance(self._projection, str) or not self._projection:
            raise ValueError("projection must be nonempty")
        self._model = model
        self._publish = publish
        self._cursor: Cursor | None = None
        self._rows: dict[str, dict[str, Any]] = {}
        self._pending: str | None = None
        self._serial = 0
        self._busy = False
        self._transform = transform
        self._state: Literal["idle", "running", "failed"] = "idle"
        self._ack: int | None = None
        self._mirror: PostgreSQLDestination[Any, T] | None = None
        self._queue: Outbox[T] | None = None
        self._delivery = delivery
        if delivery is not None:
            from ..destinations.postgresql import PostgreSQLDestination as Mirror
            from .outbox import Outbox as Queue

            # The mirror binds SQLAlchemy keys, the trigger binds physical names.
            # Checking membership alone misses two valid but swapped keys.
            if any(
                name not in delivery.table.c or delivery.table.c[name].name != name
                for name in model.model_fields
            ):
                raise ValueError(
                    "managed delivery requires matching column keys and physical names"
                )
            self._mirror = Mirror(delivery.engine, delivery.table, model, transform=self._select)
            self._queue = Queue(
                delivery.engine,
                delivery.table,
                model,
                destination=delivery.destination,
                projection=self._projection,
            )

    @staticmethod
    def from_model[S: BaseModel](
        source: type[S],
        *,
        include: set[str],
        publish: Publish[Any],
        projection: str | None = None,
        delivery: PostgreSQLDelivery | None = None,
    ) -> "EmissionDestination[Any]":
        """Derive a strict sparse patch from explicitly selected source fields.

        Args:
            source: Public Pydantic row type. Only declared fields can be selected.
            include: Nonempty allowlist of field names. Nested values are selected whole.
            publish: Async callback receiving the inferred patch envelope.
            projection: Stable view name. Defaults to table or generated model name.
            delivery: Optional PostgreSQL configuration.

        Returns:
            A destination using source annotations and field constraints, without source validators.

        Raises:
            TypeError: The source is not a concrete Pydantic type.
            ValueError: A selected field is unknown, excluded or aliased.
        """
        require_model(source)
        if not include or not include <= source.model_fields.keys():
            raise ValueError("include must select declared source fields")
        definitions: dict[str, Any] = {}
        for name in sorted(include):
            # Keep constraints and nullability. Omitted fields must never run a
            # source default factory or count as an explicit update.
            field = source.model_fields[name]
            definitions[name] = (
                Annotated[field.annotation, field],
                FieldInfo.from_field(default=None, default_factory=None, validate_default=False),
            )
        patch = create_model(
            f"{source.__name__}Patch",
            __config__=ConfigDict(extra="forbid", strict=True, frozen=True),
            **definitions,
        )
        return EmissionDestination(
            model=patch, publish=publish, projection=projection, delivery=delivery
        )

    def _select(self, source: BaseModel) -> T:
        """Require a full selection before either path computes a sparse difference."""
        value = project_value(source, self._model, self._transform)
        if value is not source and value.model_fields_set != self._model.model_fields.keys():
            raise ValueError("selected fields must be present in the source or transform")
        return value

    async def install(self, *, seed_existing: bool = False) -> None:
        """Install the mirror checkpoint and outbox once with workers stopped.

        Direct mode needs no installation. The application creates the report table.

        Args:
            seed_existing: Queue existing rows when registering a new PostgreSQL
                receiver. Later installs never reset pending deliveries.

        Raises:
            ValueError: Seeding a direct callback or installing an incompatible
                report or destination. Leave workers stopped and check the configuration.
            SQLAlchemyError: Database setup failed. Correct the cause and rerun installation.
        """
        if self._state == "running":
            raise ValueError("stop delivery before installing the destination")
        if seed_existing and self._delivery is None:
            raise ValueError("seeding existing rows requires PostgreSQL delivery")
        if self._mirror and self._queue and self._delivery:
            await self._mirror.install()
            async with self._delivery.engine.begin() as conn:
                await self._queue.install(conn, seed_existing=seed_existing)

    async def status(self) -> EmissionStatus:
        """Inspect this worker and its current progress.

        Returns:
            A diagnostic snapshot. Database counts and cursor are read separately.
        """
        pending, retrying, ack = (int(self._pending is not None), 0, self._ack)
        if self._queue:
            pending, retrying, ack = await self._queue._progress()
        return EmissionStatus(
            projection=self._projection,
            delivery="durable" if self._queue else "direct",
            state=self._state,
            pending=pending,
            retrying=retrying,
            last_acknowledged_id=ack,
            checkpoint=await self.checkpoint(),
        )

    async def _run(
        self,
        source: type[BaseModel],
        consume: Callable[[bool], Coroutine[Any, Any, Cursor]],
        live: bool,
    ) -> Cursor:
        """Own both workers. Always catch up before releasing queued state to a receiver."""
        if self._state == "running":
            raise ReplayError("emission destination already running")
        self._state = "running"
        try:
            if self._transform is None:
                missing = self._model.model_fields.keys() - source.model_fields.keys()
                if missing:
                    raise ValueError(f"unknown source fields {sorted(missing)}; supply a transform")
            queue = self._queue
            if queue is None:
                return await consume(live)
            await queue._ready()
            cursor = await consume(False)
            if not live:
                while await queue.send_one(self._publish):
                    pass
                return cursor
            async with asyncio.TaskGroup() as group:
                mirror = group.create_task(consume(True))
                sender = group.create_task(queue.forward(self._publish))
                await asyncio.wait((mirror, sender), return_when=asyncio.FIRST_COMPLETED)
                raise RuntimeError("emission worker stopped unexpectedly")
        except Exception:
            self._state = "failed"
            raise
        finally:
            if self._state == "running":
                self._state = "idle"

    async def checkpoint(self) -> Cursor | None:
        """Read progress for the next delivery.

        Returns:
            Direct callback progress or the durable staging cursor. None requests a full snapshot.
        """
        if self._mirror:
            return await self._mirror.checkpoint()
        return None if self._pending is not None else self._cursor

    @asynccontextmanager
    async def transaction(
        self, previous: Cursor | None, through: Cursor, *, replace: bool
    ) -> AsyncIterator[Callable[[Frame[Any]], Awaitable[None]]]:
        """Stage a complete delta or replacement before invoking callbacks serially.

        Args:
            previous: Expected local checkpoint.
            through: Position committed after direct acknowledgement or durable staging.
            replace: Remove missing keys after all snapshot chunks arrive.

        Yields:
            An async frame writer. No callback runs on incomplete input.

        Raises:
            ReplayError: Concurrent or stale writer. Use a single delivery task.
            ValueError: The selection cannot faithfully represent a row.
            Exception: Callback failure propagates. Retry deliver with this instance.
        """
        if self._mirror:
            async with self._mirror.transaction(previous, through, replace=replace) as writer:
                yield writer
            return
        if self._busy or previous != await self.checkpoint():
            raise ReplayError("emission destination changed during delivery")
        staged: dict[str, dict[str, Any] | None] = {}

        async def write(frame: Frame[Any]) -> None:
            for row in frame.upserts:
                value = self._select(row.value)
                fields = self._model.model_fields.keys()
                data = value.model_dump(mode="json", include=set(fields), by_alias=False)
                if not isinstance(data, dict) or data.keys() != fields:
                    raise ValueError("selected fields must be present in the source")
                staged[row.key] = data
            staged.update(dict.fromkeys(frame.removes))

        self._busy = True
        try:
            yield write
            if replace:
                for key in self._rows:
                    staged.setdefault(key, None)
                if self._pending is not None:
                    key = self._pending
                    await self._send(key, staged.pop(key, None))
            for key, data in staged.items():
                await self._send(key, data)
            self._cursor = through
        finally:
            self._busy = False

    async def _send(self, key: str, data: dict[str, Any] | None) -> None:
        """Repair an ambiguous callback even when its change has since reverted."""
        old = self._rows.get(key)
        pending = self._pending
        patch = data
        if pending != key:
            if data is None and old is None:
                return
            if old is not None and data is not None:
                patch = {k: v for k, v in data.items() if not same_value(old[k], v)}
                if not patch:
                    return
        self._serial += 1
        event = _event(self._model, self._projection, self._serial, key, patch)
        self._pending = key
        await self._publish(event)
        self._ack = event.delivery_id
        self._pending = None
        if data is None:
            self._rows.pop(key, None)
        else:
            self._rows[key] = data
