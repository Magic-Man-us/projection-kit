"""Optional SQLAlchemy reader for a caller-owned inventory table."""

import json
from dataclasses import dataclass
from typing import Any

from pydantic import BaseModel

from ..configuration.defaults import positive_int
from ..contracts.errors import StorageError, optional_dependency
from ..contracts.models import require_model
from .feed import Revision

with optional_dependency("documents", "sqlalchemy"):
    from sqlalchemy import (
        JSON,
        BigInteger,
        Column,
        ColumnElement,
        Connection,
        MetaData,
        String,
        Table,
        cast,
        select,
        update,
    )
    from sqlalchemy.exc import SQLAlchemyError
    from sqlalchemy.ext.asyncio import AsyncConnection

__all__ = ["DatabaseSource", "InventoryColumns", "reserve_revisions", "revision_counters"]

revision_counters = Table(
    "pk_revision_counters",
    MetaData(),
    Column("partition_key", String(191), primary_key=True),
    Column("position", BigInteger, nullable=False),
)


def reserve_revisions(db: Connection, partition: str, count: int = 1) -> range:
    """Reserve positions inside the transaction writing the source records.

    Initialize one counter row per partition in migrations. Updating that row
    serializes producers until commit or rollback. Use a transactional connection
    and retry the entire transaction on serialization failure.

    Args:
        db: Connection in the active producer transaction.
        partition: Initialized counter key.
        count: Positive number of consecutive revisions to allocate.

    Returns:
        Consecutive positions for this transaction only. Publish them with the source
        writes in the same commit.

    Raises:
        ValueError: The count is invalid or the connection lacks a non-autocommit
            transaction.
        StorageError: The partition counter has not been initialized.
    """
    positive_int("count", count)
    end = advance_counter(db, partition, count)
    return range(end - count + 1, end + 1)


def advance_counter(db: Connection, partition: str, count: int) -> int:
    """Serialize maintenance (zero increment) with revision allocation."""
    if not db.in_transaction():
        raise ValueError("revision reservation requires an active transaction")
    if db.dialect.detect_autocommit_setting(db.connection):
        raise ValueError("revision reservation cannot use autocommit")
    c = revision_counters.c
    match = c.partition_key == partition
    result = db.execute(update(revision_counters).where(match).values(position=c.position + count))
    if result.rowcount != 1:
        raise StorageError("missing inventory revision counter")
    end = int(db.execute(select(c.position).where(match)).scalar_one())
    return end


@dataclass(frozen=True, slots=True)
class InventoryColumns:
    """Source columns. The key is read as text and revisions must be positive integers.

    Args:
        key: Stable source identifier.
        revision: Strictly increasing source position.
        value: JSON or text value, or SQL NULL for a deletion.
    """

    key: ColumnElement[Any]  # Any key type; read_after casts it to text.
    revision: ColumnElement[int]
    value: ColumnElement[Any]  # JSON or text body; SQL NULL is a tombstone.


class DatabaseSource[S: BaseModel]:
    """Read (key, revision, decoded value or NULL) from a caller-owned table.

    The source builds the seek, order and limit itself. ``where`` scopes the
    partition, for example ``builds.c.tenant == tenant``; pass ``true()`` only
    for an unscoped table. Use one table or alias and a dedicated connection.

    Args:
        model: Model for each non-null document.
        connection: Dedicated async read connection.
        columns: Key, revision and body expressions from the same table.
        where: Application-supplied predicate restricting the partition.

    Raises:
        TypeError: The document model is not a concrete Pydantic class.
        ValueError: The columns and predicate do not resolve to a single source.
            Use the same table or alias for all expressions.
    """

    def __init__(
        self,
        model: type[S],
        connection: AsyncConnection,
        columns: InventoryColumns,
        where: ColumnElement[bool],
    ):
        require_model(model)
        self.model = model
        self.connection = connection
        self.columns = columns
        self._native_json = isinstance(columns.value.type, JSON)
        self.query = (
            select(
                cast(columns.key, String),
                columns.revision,
                columns.value,
                columns.value.is_(None),
            )
            .where(where)
            .order_by(columns.revision)
        )
        if len(self.query.get_final_froms()) != 1:
            raise ValueError("inventory columns and scope must reference a single source")

    async def read_after(self, mark: int, limit: int) -> tuple[Revision[S], ...]:
        """Read a committed page and close its transaction before decoding.

        Only SQL NULL denotes a deletion. Drivers can decode a JSON null to
        the same Python None, so the query also selects the SQL null flag.

        Args:
            mark: Exclusive durable lower bound.
            limit: Maximum committed rows to return in revision order.

        Returns:
            Up to limit revisions after mark in ascending order. A SQL NULL body represents
            deletion.

        Raises:
            StorageError: The inventory query failed.
            ValueError: The limit is invalid or a stored document cannot be decoded
                into the declared model.
        """
        positive_int("inventory limit", limit)
        query = self.query.where(self.columns.revision > mark).limit(limit)
        try:
            async with self.connection.begin():
                rows = (await self.connection.execute(query)).all()
        except SQLAlchemyError as exc:
            raise StorageError("inventory read failed") from exc
        return tuple(
            Revision[S](
                key=key,
                revision=position,
                value=None
                if deleted
                else decode_document(self.model, value, native_json=self._native_json),
            )
            for key, position, value, deleted in rows
        )


def decode_document[T: BaseModel](model: type[T], value: object, *, native_json: bool = True) -> T:
    """Apply JSON semantics to driver-decoded documents, including strict UUIDs and tuples."""
    if value is None:
        raise ValueError("JSON null is not a document. Use SQL NULL for deletion")
    if not native_json and isinstance(value, (str, bytes, bytearray)):
        return model.model_validate_json(value)
    return model.model_validate_json(json.dumps(value))
