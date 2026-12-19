"""Selective PostgreSQL mirrors for application-owned reporting tables."""

from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from copy import copy
from itertools import batched
from typing import Any

from pydantic import BaseModel

from ..configuration.defaults import CHUNK_SIZE
from ..contracts.adapters import project_value
from ..contracts.errors import ReplayError, StorageError, optional_dependency
from ..contracts.models import Cursor, Frame, Row, require_model

with optional_dependency("postgresql", "sqlalchemy"):
    from sqlalchemy import (
        CHAR,
        NCHAR,
        TEXT,
        VARCHAR,
        Column,
        ColumnDefault,
        Enum,
        MetaData,
        String,
        Table,
        Text,
        Unicode,
        UnicodeText,
        delete,
        or_,
        select,
        text,
    )
    from sqlalchemy import cast as sql_cast
    from sqlalchemy.dialects.postgresql import JSONB, insert
    from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine
    from sqlalchemy.schema import CreateTable

__all__ = ["PostgreSQLDestination"]


def _stage_column(column: Column[Any]) -> Column[Any]:
    """Bind existing types without taking ownership of the application's schema.

    Callable defaults must run once per staged parameter set. INSERT FROM SELECT
    would evaluate a Python callable only once for the entire replacement.
    """
    kind = column.type
    if isinstance(kind, Enum):
        enum_type = copy(kind)
        enum_type.inherit_schema = False
        kind = enum_type
    default = column.default
    return Column(
        column.name,
        kind,
        key=column.key,
        primary_key=column.primary_key,
        default=default.arg if isinstance(default, ColumnDefault) and default.is_callable else None,
    )


class PostgreSQLDestination[S: BaseModel, T: BaseModel]:
    """Mirror one authorized view to a dedicated PostgreSQL table.

    Only use a table owned entirely by this destination. Replacements delete every
    absent key. Install once before delivery. Use a separate connection pool from
    the publisher and stop the old worker before changing grants or mappings.

    Args:
        engine: Host-owned transactional async PostgreSQL engine.
        table: Existing SQLAlchemy table with one immediate TEXT or VARCHAR primary key. One
            table holds one complete view, including its deletion policy.
        model: Output model whose declared fields name the non-key columns to write.
            Use native Python values compatible with their SQL column types.
            Omit excluded fields. Bounded strings must fit without truncation.
        transform: Optional synchronous mapping from a public value to the output model.
            Omit to select matching attributes.

    Raises:
        TypeError: The output is not a concrete Pydantic model.
        ValueError: Wrong dialect, invalid primary key or incompatible column selection.
    """

    def __init__(
        self,
        engine: AsyncEngine,
        table: Table,
        model: type[T],
        *,
        transform: Callable[[S], T] | None = None,
    ) -> None:
        require_model(model)
        if engine.dialect.name != "postgresql" or table.name.startswith("pk_"):
            raise ValueError("use a dedicated PostgreSQL table outside the pk_ namespace")
        keys = list(table.primary_key.columns)
        if len(keys) != 1 or type(keys[0].type) not in (
            String,
            Text,
            Unicode,
            UnicodeText,
            TEXT,
            VARCHAR,
        ):
            raise ValueError("a single exact TEXT or VARCHAR primary key is required")
        self._key = keys[0]
        self._columns = set(model.model_fields)
        if (
            not self._columns
            or self._key.key in self._columns
            or not self._columns <= set(table.c.keys())
        ):
            raise ValueError("model fields must select non-key destination columns")
        for name, field in model.model_fields.items():
            if field.exclude or getattr(field, "exclude_if", None) is not None:
                raise ValueError(
                    f"excluded field {name!r} cannot be mirrored, use a narrower model"
                )
        columns = [self._key, *(table.c[name] for name in model.model_fields)]
        self._limits: dict[str, int] = {}
        for column in columns:
            kind = column.type
            if isinstance(kind, (CHAR, NCHAR)):
                raise ValueError(f"fixed-width column {column.name!r} cannot preserve text")
            if isinstance(kind, String) and not isinstance(kind, Enum) and kind.length is not None:
                self._limits[column.key] = kind.length
        columns.extend(
            c
            for c in table.c
            if c is not self._key
            and c.key not in self._columns
            and c.default is not None
            and c.default.is_callable
        )
        self._stage = Table(
            "pk_mirror_stage",
            MetaData(),
            *(_stage_column(c) for c in columns),
            prefixes=["TEMPORARY"],
            postgresql_on_commit="DROP",
        )
        self._engine = engine
        self._table = table
        self._model = model
        self._transform = transform
        self._progress = Table(
            "pk_mirror_cursors",
            MetaData(),
            Column("destination", Text, primary_key=True),
            Column("position", Text),
            schema=table.schema,
        )
        self._match = self._progress.c.destination == table.name
        statement = insert(table)
        changes = {name: statement.excluded[name] for name in model.model_fields}
        self._upsert = statement.on_conflict_do_update(
            index_elements=[self._key],
            set_=changes,
            # Keep stored numeric spellings visible to the outbound trigger.
            where=or_(
                *(
                    sql_cast(table.c[name], Text)
                    .collate("C")
                    .is_distinct_from(sql_cast(value, Text))
                    if isinstance(table.c[name].type, JSONB)
                    else table.c[name].is_distinct_from(value)
                    for name, value in changes.items()
                )
            ),
        )

    async def install(self) -> None:
        """Create the shared checkpoint table and reserve this target during migration.

        Run serially with schema privileges after creating the application table.
        Repeated installation preserves committed progress. Run again after migrations.

        Raises:
            ValueError: The installed key or text columns cannot preserve the declared values.
        """
        async with self._engine.begin() as conn:
            # Metadata can drift from the actual table. Nondeterministic collations
            # can collapse distinct keys even when the declared type is TEXT.
            table = conn.dialect.identifier_preparer.format_table(self._table)
            result = await conn.execute(
                text("""
                SELECT a.attname,
                       i.indimmediate AND i.indnkeyatts = 1 AND c.collisdeterministic
                         AND a.atttypid IN ('text'::regtype, 'varchar'::regtype) AS exact_key,
                       a.atttypid = 'bpchar'::regtype AS fixed_width,
                       CASE WHEN a.atttypid = 'varchar'::regtype AND a.atttypmod >= 4
                            THEN a.atttypmod - 4 END AS max_length
                FROM pg_catalog.pg_attribute a
                LEFT JOIN pg_catalog.pg_index i
                  ON i.indrelid = a.attrelid AND i.indisprimary AND i.indkey[0] = a.attnum
                LEFT JOIN pg_catalog.pg_collation c ON c.oid = i.indcollation[0]
                WHERE a.attrelid = to_regclass(:relation) AND a.attnum > 0 AND NOT a.attisdropped
            """),
                {"relation": table},
            )
            installed = {row.attname: row for row in result}
            if self._key.name not in installed or not installed[self._key.name].exact_key:
                raise ValueError(
                    "expected an immediate TEXT or VARCHAR primary key with deterministic collation"
                )
            for column in self._stage.c:
                if column.key != self._key.key and column.key not in self._columns:
                    continue  # Application defaults are outside the projection contract.
                actual = installed.get(column.name)
                if actual is None or actual.fixed_width:
                    raise ValueError(f"missing or fixed-width reporting column {column.name!r}")
                limit = self._limits.get(column.key)
                if actual.max_length is not None and (limit is None or actual.max_length < limit):
                    raise ValueError(f"declare the installed VARCHAR length for {column.name!r}")
            await conn.run_sync(self._progress.create, checkfirst=True)
            await conn.execute(
                insert(self._progress).values(destination=self._table.name).on_conflict_do_nothing()
            )

    async def _read(self, conn: AsyncConnection, *, lock: bool = False) -> Cursor | None:
        query = select(self._progress.c.position).where(self._match)
        row = (await conn.execute(query.with_for_update() if lock else query)).one_or_none()
        if row is None:
            raise StorageError("install the destination before delivery")
        return Cursor.model_validate_json(row.position) if row.position is not None else None

    async def checkpoint(self) -> Cursor | None:
        """Read the last complete delivery without holding a connection during replay.

        Returns:
            The committed cursor or None before the first snapshot.
        """
        async with self._engine.connect() as conn:
            return await self._read(conn)

    def _values(self, row: Row[S]) -> dict[str, object]:
        """Keep SQL keys exact and never emit undeclared fields from a custom serializer."""
        output = project_value(row.value, self._model, self._transform)
        fields = output.model_dump(
            mode="python", round_trip=True, by_alias=False, include=self._columns
        )
        if not isinstance(fields, dict) or fields.keys() != self._columns:
            raise ValueError("serialized output must contain exactly the selected columns")
        values = {self._key.key: row.key, **fields}
        # PostgreSQL may silently trim trailing spaces when a VARCHAR bound is exceeded.
        for name, limit in self._limits.items():
            value = values[name]
            if isinstance(value, str) and len(value) > limit:
                raise ValueError(f"column {name!r} exceeds its VARCHAR length")
        return values

    @asynccontextmanager
    async def transaction(
        self, previous: Cursor | None, through: Cursor, *, replace: bool
    ) -> AsyncIterator[Callable[[Frame[S]], Awaitable[None]]]:
        """Commit a complete replacement or one delta together with progress.

        Args:
            previous: Expected stored cursor, including None on first delivery.
            through: New cursor to persist on success.
            replace: Remove absent keys after the last snapshot chunk.

        Yields:
            A frame writer for deliver. Errors or cancellation roll back staged changes.

        Raises:
            ReplayError: A concurrent consumer already advanced this destination.
            ValueError: Autocommit is enabled, a string is too long or serialization changed the selected fields.
        """
        async with self._engine.begin() as conn:
            if await conn.run_sync(lambda c: c.dialect.detect_autocommit_setting(c.connection)):
                raise ValueError("destination requires a transactional connection")
            if await self._read(conn, lock=True) != previous:
                raise ReplayError("destination changed during delivery")
            # Stage selected values on the server so obsolete unique values can be
            # released before any replacement row is applied, even across chunks.
            stage = self._stage
            if replace:
                await conn.execute(CreateTable(stage))
            statement = stage.insert() if replace else self._upsert

            async def write(frame: Frame[S]) -> None:
                for keys in batched(frame.removes, CHUNK_SIZE):
                    await conn.execute(delete(self._table).where(self._key.in_(keys)))
                for rows in batched(frame.upserts, CHUNK_SIZE):
                    await conn.execute(statement, [self._values(row) for row in rows])

            yield write
            if replace:
                present = (
                    select(stage.c[self._key.key])
                    .where(stage.c[self._key.key] == self._key)
                    .exists()
                )
                await conn.execute(delete(self._table).where(~present))
                await conn.execute(self._upsert.from_select(stage.c.keys(), select(stage)))
            await conn.execute(
                self._progress.update()
                .where(self._match)
                .values(position=through.model_dump_json())
            )
