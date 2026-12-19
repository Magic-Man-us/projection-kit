"""Versioned, selected current-state changes for async application callbacks."""

import asyncio
import json
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine
from contextlib import asynccontextmanager
from copy import copy
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal, Self

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SerializationInfo,
    create_model,
    field_serializer,
    model_validator,
)

from ._sync.identity import same_value
from .adapters import _project
from .errors import ReplayError
from .models import Cursor, Frame, Key, _require_model, _specialize

if TYPE_CHECKING:
    from sqlalchemy import Table
    from sqlalchemy.ext.asyncio import AsyncEngine

    from .outbox import Outbox
    from .postgresql import PostgreSQLDestination
else:
    # Keep the base installation independent of the optional SQL driver.
    AsyncEngine = Table = object

__all__ = ["Emission", "EmissionDestination", "EmissionStatus", "PostgreSQLDelivery", "Publish"]


@dataclass(frozen=True, slots=True, kw_only=True)
class PostgreSQLDelivery:
    """Configure a dedicated PostgreSQL report and sender. Install the postgresql extra.

    Args:
        engine: Host-owned async PostgreSQL engine, kept open for the entire delivery.
        table: Schema-qualified report table with one text primary key.
        destination: Stable queue name unique in that schema. Use one owner per report.
    """

    engine: AsyncEngine
    table: Table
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


class Emission[T: BaseModel](
    BaseModel, frozen=True, extra="forbid", strict=True, json_schema_mode_override="validation"
):
    """Apply a sparse upsert or remove one previously visible record.

    Args:
        schema_version: Envelope format, currently 1.
        projection: Stable application name for this view.
        event_type: record.updated for inserts and patches, record.removed for removals.
        delivery_id: Increasing sender identity scoped to a destination lifetime.
        record_id: Stable key within this view.
        changes: Selected fields only. A null patch removes the record.

    Raises:
        ValueError: The operation and selected fields disagree.
    """

    schema_version: Literal[1] = 1
    projection: Key
    event_type: Literal["record.updated", "record.removed"]
    delivery_id: int = Field(gt=0)
    record_id: Key
    changes: T | None

    @property
    def is_removal(self) -> bool:
        """True for deletion or loss of visibility."""
        return self.changes is None

    @property
    def changed_fields(self) -> frozenset[str]:
        """Names supplied in the patch, including explicit nulls."""
        return frozenset(self.changes.model_fields_set) if self.changes is not None else frozenset()

    def changed(self, name: str) -> bool:
        """Check whether a field was sent.

        Args:
            name: Declared field name.

        Returns:
            True for a present value or clear. Removals have no fields.
        """
        return self.changes is not None and name in self.changes.model_fields_set

    @model_validator(mode="after")
    def _check_patch(self) -> Self:
        if (self.changes is None) != (self.event_type == "record.removed"):
            raise ValueError("only removals use null changes")
        if self.changes is not None:
            fields = self.changes.model_fields_set
            if not fields or not fields <= type(self.changes).model_fields.keys():
                raise ValueError("expected a nonempty selection of declared fields")
        return self

    @field_serializer("changes", when_used="unless-none")
    def _patch(self, value: T, info: SerializationInfo) -> dict[str, Any]:
        """Keep explicit nulls while omitting defaults absent from this patch."""
        fields = value.model_fields_set
        data = value.model_dump(mode=info.mode, include=fields, by_alias=False)
        if not isinstance(data, dict) or data.keys() != fields:
            raise ValueError("serialized patch must preserve every changed field")
        return data


type Publish[T: BaseModel] = Callable[[Emission[T]], Awaitable[None]]


def _selection(model: type[BaseModel]) -> None:
    _require_model(model)
    fields = model.model_fields
    if not fields:
        raise ValueError("select at least one field")
    for name, field in fields.items():
        if field.validation_alias not in (None, name) or field.serialization_alias not in (
            None,
            name,
        ):
            raise ValueError(
                f"{name}: patch validation aliases and serialization aliases must match field names"
            )
        if field.exclude or getattr(field, "exclude_if", None) is not None:
            raise ValueError("omit excluded fields from the emission model")
        if len(fields) > 1 and field.is_required():
            raise ValueError("multi-field patches need defaults for omitted fields")


def _event[T: BaseModel](
    model: type[T], projection: str, delivery_id: int, key: str, patch: dict[str, Any] | None
) -> Emission[T]:
    """Validate exactly the selected JSON before handing it to an application."""
    changes = None
    if patch is not None:
        changes = model.model_validate_json(json.dumps(patch, allow_nan=False))
        if changes.model_fields_set != patch.keys():
            raise ValueError("pending fields do not match the emission model")
    event: Emission[T] = _specialize(Emission, model)(
        projection=projection,
        delivery_id=delivery_id,
        record_id=key,
        event_type="record.removed" if patch is None else "record.updated",
        changes=changes,
    )
    if not same_value(event.model_dump(mode="json")["changes"], patch):
        raise ValueError("serialized patch must preserve every changed field")
    return event


class EmissionDestination[T: BaseModel]:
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
            from .outbox import Outbox as Queue
            from .postgresql import PostgreSQLDestination as Mirror

            self._mirror = Mirror(delivery.engine, delivery.table, model, transform=self._select)
            self._queue = Queue(
                delivery.engine,
                delivery.table,
                model,
                destination=delivery.destination,
                projection=self._projection,
            )

    @classmethod
    def from_model[S: BaseModel](
        cls,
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
        _require_model(source)
        if not include or not include <= source.model_fields.keys():
            raise ValueError("include must select declared source fields")
        definitions: dict[str, Any] = {}
        for name in sorted(include):
            field = copy(source.model_fields[name])
            field.default_factory = None
            field.default = None
            field.validate_default = False
            definitions[name] = (field.annotation, field)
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
        value = _project(source, self._model, self._transform)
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
