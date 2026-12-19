"""Transactional PostgreSQL delivery for projection_kit.emissions."""

import asyncio
import json
import logging
from pathlib import Path

from pydantic import BaseModel

from ..contracts.errors import TransientSourceError, optional_dependency
from ..ingestion.scheduling import run_polling
from .events import Publish, _event, _selection

with optional_dependency("postgresql", "sqlalchemy"):
    from sqlalchemy import Table, text
    from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

__all__ = ["Outbox"]


class Outbox[T: BaseModel]:
    """Optional outbound event bridge for one PostgreSQL mirror and receiver.

    Args:
        db: Sender engine. Use one sender per destination.
        table: Schema-qualified reporting table with one stable text primary key.
        model: Patch model selecting physical column names. Give each field a
            default when a patch can omit it. Omit private fields entirely.
        projection: Wire view name, defaulting to the table name.
        destination: Stable identifier unique within the schema, up to 40 UTF-8
            bytes. Reserves the table and trigger named <destination>_outbox.

    Raises:
        ValueError: An identifier, model or column selection is incompatible.
    """

    def __init__(
        self,
        db: AsyncEngine,
        table: Table,
        model: type[T],
        *,
        destination: str,
        projection: str | None = None,
    ) -> None:
        fields = model.model_fields
        keys = list(table.primary_key.columns)
        if db.dialect.name != "postgresql" or not table.schema or len(keys) != 1:
            raise ValueError("use a schema-qualified PostgreSQL report with one primary key")
        key = keys[0].name
        names = sorted(fields)
        identifiers = [table.schema, table.name, key, destination, *names]
        if (
            not all(n.isidentifier() and len(n.encode()) <= 63 for n in identifiers)
            or len(destination.encode()) > 40
        ):
            raise ValueError("use simple SQL identifiers and a destination of at most 40 bytes")
        if not names or not fields.keys() <= {c.name for c in table.c if not c.primary_key}:
            raise ValueError("select existing non-key report columns by field name")
        _selection(model)
        self._projection = str(table.name) if projection is None else projection
        if not self._projection:
            raise ValueError("projection must be nonempty")
        self._db = db
        self._model = model
        self._name = f"{destination}_outbox"
        self._schema = f'"{table.schema}"'
        self._queue = f'{self._schema}."{self._name}"'
        self._targets = f'{self._schema}."pk_emission_targets"'
        self._source = f'{self._schema}."{table.name}"'
        self._key = f'"{key}"'
        self._contract = [table.name, key, *names]

    async def install(self, conn: AsyncConnection, *, seed_existing: bool = False) -> None:
        """Register the selection and install its trigger with both workers stopped.

        Args:
            conn: Migration connection inside a transaction on the sender database.
            seed_existing: Queue selected columns for a new, empty receiver on
                first registration only. Reinstallation preserves pending deliveries.

        Raises:
            ValueError: The queue lacks a matching contract and explicit projection.
            SQLAlchemyError: The source or outbox schema is incomplete, or installation
                failed. Roll back and migrate existing data before retrying.
        """
        # One durable binding prevents two independently deployed senders from
        # replacing each other's selections, even when the queue is empty.
        await conn.exec_driver_sql(f"""
            CREATE TABLE IF NOT EXISTS {self._targets} (
                name text PRIMARY KEY,
                contract text[] NOT NULL,
                wire_projection text NOT NULL,
                last_ack bigint
            )
        """)
        # Never adopt an existing queue or reset a registered delivery sequence.
        registered = await conn.scalar(
            text(f"""
            INSERT INTO {self._targets} (name, contract, wire_projection)
            SELECT :name, :contract, :view WHERE pg_catalog.to_regclass(:queue) IS NULL
            ON CONFLICT (name) DO NOTHING RETURNING name
        """),
            {
                "name": self._name,
                "contract": self._contract,
                "view": self._projection,
                "queue": self._queue,
            },
        )
        await self._check_contract(conn)
        if registered is None:
            await conn.exec_driver_sql(
                f"SELECT id, delivery_id, changes, available_at, retry_seconds FROM {self._queue} LIMIT 0"
            )
        columns = [f'"{name}"' for name in self._contract[2:]]
        await conn.exec_driver_sql(
            f"SELECT {self._key}, {', '.join(columns)} FROM {self._source} LIMIT 0"
        )
        values = ", ".join(
            f"""('{name}', to_jsonb(NEW."{name}"), to_jsonb(OLD."{name}"))"""
            for name in self._contract[2:]
        )
        template = Path(__file__).with_name("outbound.sql").read_text()
        await conn.exec_driver_sql(
            template.format(
                name=self._name,
                queue=self._queue,
                source=self._source,
                function=f'{self._schema}."emit_{self._name}"',
                key=self._key,
                values=values,
            )
        )

        if seed_existing and registered is not None:
            # The trigger and initial queue become visible in the same transaction.
            # Serialize only the selected columns, even for reports with private fields.
            await conn.execute(
                text(f"""
                INSERT INTO {self._queue} (id, changes)
                SELECT selected.{self._key}, to_jsonb(selected.*) - :key
                FROM (SELECT {self._key}, {", ".join(columns)} FROM {self._source}) AS selected
                """),
                {"key": self._contract[1]},
            )

    async def _check_contract(self, conn: AsyncConnection) -> None:
        """Require the selected fields, projection and acknowledgement column before delivery."""
        registered = (
            await conn.execute(
                text(
                    f"SELECT contract, wire_projection, last_ack FROM {self._targets} WHERE name=:name"
                ),
                {"name": self._name},
            )
        ).first()
        if registered is None:
            raise ValueError("missing outbox contract for this queue")
        if registered[0] != self._contract or registered[1] != self._projection:
            raise ValueError(
                "destination contract differs from the installed selection or projection"
            )

    async def _ready(self) -> None:
        """Fail before advancing the mirror when installation is missing or disabled."""
        async with self._db.connect() as conn:
            active = await conn.scalar(
                text("""
                SELECT EXISTS (
                    SELECT 1 FROM pg_catalog.pg_trigger
                    WHERE tgrelid = pg_catalog.to_regclass(:source)
                      AND tgname = :name AND tgenabled IN ('O','A')
                )
            """),
                {"source": self._source, "name": self._name},
            )
            if not active:
                raise ValueError(
                    "missing or disabled outbox trigger; run destination.install() before delivery"
                )
            await self._check_contract(conn)

    async def _progress(self) -> tuple[int, int, int | None]:
        """Read queue metadata without decoding payloads or claiming pending work."""
        async with self._db.connect() as conn:
            await self._check_contract(conn)
            row = (
                await conn.execute(
                    text(f"""
                SELECT count(*),count(*) FILTER (WHERE retry_seconds > 1),
                    (SELECT last_ack FROM {self._targets} WHERE name=:name)
                FROM {self._queue}
            """),
                    {"name": self._name},
                )
            ).one()
            return row[0], row[1], row[2]

    async def send_one(self, publish: Publish[T]) -> bool:
        """Attempt one due delivery without holding a connection during publish.

        Args:
            publish: Await acknowledgement with a bounded timeout.

        Returns:
            True after an attempt, including a deferred retry. False if nothing is due.

        Raises:
            ValueError: The pending fields disagree with the model.
            Exception: Validation, permanent callback and database failures propagate.
                Cancellation leaves the latest delivery pending.
        """
        async with self._db.connect() as conn:
            await self._check_contract(conn)
            result = await conn.execute(
                text(f"""
                    SELECT delivery_id, id, changes::text AS payload
                    FROM {self._queue}
                    WHERE available_at <= statement_timestamp()
                    ORDER BY available_at, delivery_id LIMIT 1
                """)
            )
            pending = result.mappings().first()
        if pending is None:
            return False

        # Release the connection before network I/O. A newer value can replace this one.
        payload = pending["payload"]
        patch = None if payload is None else json.loads(payload)
        if payload is not None and not isinstance(patch, dict):
            raise ValueError("only SQL NULL may remove a record")
        update = _event(
            self._model,
            self._projection,
            pending["delivery_id"],
            pending["id"],
            patch,
        )
        accepted = False
        try:
            await publish(update)
            accepted = True
        except (ConnectionError, TimeoutError, TransientSourceError):
            # Store the delay on this delivery only. A newer version starts ready.
            finish = text(f"""
                UPDATE {self._queue}
                SET available_at = statement_timestamp() + make_interval(secs => retry_seconds),
                    retry_seconds = LEAST(60, retry_seconds * 2)
                WHERE delivery_id = :sent
            """)
            logging.getLogger(__name__).warning("Outbound event delivery deferred")
        else:
            finish = text(f"DELETE FROM {self._queue} WHERE delivery_id = :sent")
        async with self._db.begin() as conn:
            await conn.execute(finish, {"sent": update.delivery_id})
            if accepted:
                await conn.execute(
                    text(f"UPDATE {self._targets} SET last_ack=:sent WHERE name=:name"),
                    {"sent": update.delivery_id, "name": self._name},
                )
        return True

    async def forward(self, publish: Publish[T]) -> None:
        """Run one sender until cancelled. Retries are scheduled per delivery.

        Args:
            publish: Return only after acknowledgement. Use a bounded transport timeout.

        Raises:
            Exception: Nonretryable errors propagate to the application's supervisor.
        """

        async def scan() -> None:
            if not await self.send_one(publish):
                await asyncio.sleep(1)

        await run_polling(scan)
