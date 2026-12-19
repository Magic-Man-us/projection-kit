"""Optional SQLAlchemy document inventory with transactional, idempotent batch writes."""

import json
from typing import Annotated, Any, Self
from uuid import uuid4

from pydantic import BaseModel, Field, TypeAdapter, model_validator

from ._defaults import MAX_POSITION
from ._sync.identity import (
    IdentityError,
    encode_identity,
    identity_hash,
    round_trips,
    validate_numbers,
    validated_identity,
)
from .errors import RevisionConflict, StorageError, _optional
from .inventory import (
    DatabaseSource,
    InventoryColumns,
    _advance_counter,
    decode_document,
    reserve_revisions,
    revision_counters,
)
from .models import Contract, Key, Position, _instance, _require_model, _specialize

with _optional("documents", "sqlalchemy"):
    from sqlalchemy import (
        JSON,
        BigInteger,
        Column,
        Index,
        MetaData,
        String,
        Table,
        Text,
        UniqueConstraint,
        delete,
        select,
    )
    from sqlalchemy.dialects.postgresql import JSONB
    from sqlalchemy.exc import SQLAlchemyError
    from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

__all__ = [
    "DocumentRepository",
    "Mutation",
    "PruneResult",
    "RetentionPolicy",
    "WriteReceipt",
    "WriteRequest",
]


class Mutation[T: BaseModel](Contract):
    """An explicit null is a deletion. Omitting value is invalid.

    Args:
        key: Stable document identifier.
        value: Replacement object or explicit None to delete.
    """

    key: Key
    value: Annotated[T, _instance] | None


class WriteRequest[T: BaseModel](Contract):
    """Retry one logical batch with the same request ID and identical contents.

    Args:
        request_id: Stable ID for one logical transaction.
        records: One to 500 distinct mutations.
    """

    request_id: Key = Field(max_length=128)
    records: tuple[Mutation[T], ...] = Field(min_length=1, max_length=500, strict=False)

    @model_validator(mode="after")
    def distinct(self) -> Self:
        """Reject duplicate keys before reserving revisions.

        Returns:
            The write request in the original mutation order.

        Raises:
            ValueError: A key occurs more than once in the batch.
        """
        if len({r.key for r in self.records}) != len(self.records):
            raise ValueError("duplicate document key")
        return self


class WriteReceipt(Contract):
    """Committed source positions, independent of downstream projection cursors.

    Args:
        request_id: Correlation ID for the committed transaction.
        first: First allocated revision, inclusive.
        last: Last allocated revision, inclusive.
    """

    request_id: Key
    first: int
    last: int


class RetentionPolicy(Contract):
    """Empty consumers keep all tombstones. None keeps all request receipts.

    Args:
        consumers: Reader names whose checkpoints protect deletions.
        keep_receipts: Number of recent request IDs to retain, or None for all.
        batch_size: Maximum deletions per table per call.
    """

    consumers: frozenset[Key] = frozenset()
    keep_receipts: int | None = Field(default=None, ge=1, le=MAX_POSITION)
    batch_size: int = Field(default=500, ge=1, le=500)


class PruneResult(Contract):
    """Deleted rows in one committed maintenance transaction.

    Args:
        tombstones: Deletions retired after all readers advanced.
        receipts: Expired request IDs removed.
    """

    tombstones: Position
    receipts: Position


_key = TypeAdapter(Key)
_checkpoints = TypeAdapter(dict[Key, Position])
_metadata = MetaData()
_documents = Table(
    "pk_documents",
    _metadata,
    Column("namespace", String(64), primary_key=True),
    Column("key_hash", String(64), primary_key=True),
    Column("record_key", Text, nullable=False),
    Column("revision", BigInteger, nullable=False),
    Column("body", JSON(none_as_null=True).with_variant(JSONB(none_as_null=True), "postgresql")),
    UniqueConstraint("namespace", "revision"),
)
_receipts = Table(
    "pk_document_receipts",
    _metadata,
    Column("namespace", String(64), primary_key=True),
    Column("request_hash", String(64), primary_key=True),
    Column("digest", String(64), nullable=False),
    Column("first_revision", BigInteger, nullable=False),
)


_receipt_order = Index("pk_receipts_by_revision", _receipts.c.namespace, _receipts.c.first_revision)


def _batch_identity[T: BaseModel](
    batch: WriteRequest[T], *, legacy: bool = False
) -> tuple[dict[str, Any], str]:
    """Keep existing receipt digests, then allow distinct alias choices per mutation."""
    try:
        return validated_identity(batch, "documents", legacy=legacy)
    except IdentityError:
        if len(batch.records) < 2:
            raise
        data = batch.model_dump(mode="json", round_trip=True, exclude={"records"})
        data["records"] = [
            validated_identity(record, "document", legacy=legacy)[0] for record in batch.records
        ]
        encoded = encode_identity(data)
        # Check the complete contract too, including batch size and distinct keys.
        if not round_trips(batch, encoded):
            raise
        return data, encoded


def _matches_legacy[T: BaseModel](batch: WriteRequest[T], digest: str) -> bool:
    """Accept raw and partially normalized receipts only on a digest mismatch."""
    original = batch.model_dump(mode="json", round_trip=True)
    if identity_hash(encode_identity(original)) == digest:
        return True
    try:
        _, previous = _batch_identity(batch, legacy=True)
    except IdentityError:
        return False
    return identity_hash(previous) == digest


class DocumentRepository[T: BaseModel]:
    """One model and revision sequence per trusted partition and collection.

    JSON integers must fit signed 64 bits. Floats must be finite with magnitude
    below 1e16. An invalid document rejects the batch before reserving revisions.

    Args:
        model: Pydantic object stored as JSON.
        db: Application-owned async SQLAlchemy engine.
        partition: Stable isolation key for the source.
        collection: Identifier used in the write route and storage namespace.

    Raises:
        TypeError: The document model is not a concrete Pydantic class.
        ValueError: The partition is blank or the collection is not a Python
            identifier of at most 64 characters.
    """

    def __init__(self, model: type[T], db: AsyncEngine, *, partition: str, collection: str):
        _require_model(model)
        if not partition.strip() or not collection.isidentifier() or len(collection) > 64:
            raise ValueError("supply a partition and collection identifier")
        self.collection = collection
        self.model = model
        self.request: type[WriteRequest[T]] = _specialize(WriteRequest, model)
        self._db = db
        self._space = identity_hash(json.dumps([partition, collection]))

    async def install(self) -> None:
        """Run serially during migration, before starting any producers."""
        async with self._db.begin() as conn:
            await conn.run_sync(revision_counters.metadata.create_all)
            await conn.run_sync(_metadata.create_all)
            await conn.run_sync(_receipt_order.create, checkfirst=True)
            pos = await conn.scalar(
                select(revision_counters.c.position).where(
                    revision_counters.c.partition_key == self._space
                )
            )
            if pos is None:
                await conn.execute(
                    revision_counters.insert().values(partition_key=self._space, position=0)
                )

    async def prune(
        self, policy: RetentionPolicy, *, checkpoints: dict[str, int] | None = None
    ) -> PruneResult:
        """Remove at most batch_size rows per table under the producer lock.

        Args:
            policy: Retention and deletion limits.
            checkpoints: Durable positions for every configured consumer.

        Returns:
            Counts of deleted tombstones and receipts. A full batch may leave more work for
            the next call.

        Raises:
            ValueError: Checkpoints do not match the configured consumers or exceed the source
                head.
            StorageError: Retention could not finish its transaction.
        """
        marks = _checkpoints.validate_python(
            {} if checkpoints is None else checkpoints, strict=True
        )
        if marks.keys() != policy.consumers:
            raise ValueError("supply the durable source watermark of every configured consumer")
        docs, ids = _documents.c, _receipts.c
        removed_docs = removed_ids = 0
        try:
            async with self._db.begin() as conn:
                head = await conn.run_sync(_advance_counter, self._space, 0)
                if marks:
                    if max(marks.values()) > head:
                        raise ValueError("checkpoint exceeds source head")
                    eligible = (
                        docs.namespace == self._space,
                        docs.body.is_(None),
                        docs.revision <= min(marks.values()),
                    )
                    revisions = await conn.scalars(
                        select(docs.revision)
                        .where(*eligible)
                        .order_by(docs.revision)
                        .limit(policy.batch_size)
                    )
                    removed_docs = (
                        await conn.execute(
                            delete(_documents).where(*eligible, docs.revision.in_(revisions.all()))
                        )
                    ).rowcount
                if policy.keep_receipts is not None:
                    scope = ids.namespace == self._space
                    cutoff = (
                        select(ids.first_revision)
                        .where(scope)
                        .order_by(ids.first_revision.desc())
                        .offset(policy.keep_receipts)
                        .limit(1)
                        .scalar_subquery()
                    )
                    expired = await conn.scalars(
                        select(ids.request_hash)
                        .where(scope, ids.first_revision <= cutoff)
                        .order_by(ids.first_revision)
                        .limit(policy.batch_size)
                    )
                    removed_ids = (
                        await conn.execute(
                            delete(_receipts).where(scope, ids.request_hash.in_(expired.all()))
                        )
                    ).rowcount
        except SQLAlchemyError as exc:
            raise StorageError("document retention failed") from exc
        return PruneResult(tombstones=removed_docs, receipts=removed_ids)

    def source(self, reader: AsyncConnection) -> DatabaseSource[T]:
        """Bind an independently owned reader for the existing ChangeFeed.

        Args:
            reader: Open connection reserved for inventory reads.

        Returns:
            A revision source scoped to this partition and collection. Keep the reader
            connection open while consuming it.
        """
        c = _documents.c
        return DatabaseSource(
            self.model,
            reader,
            InventoryColumns(c.record_key, c.revision, c.body),
            c.namespace == self._space,
        )

    async def get(self, key: str) -> T | None:
        """Read one document by its stable key.

        Args:
            key: Stable document identifier.

        Returns:
            The decoded document, or None for a deleted or unknown key.

        Raises:
            ValidationError: The key or stored document fails validation.
        """
        key = _key.validate_python(key, strict=True)
        async with self._db.connect() as conn:
            docs = _documents.c
            result = await conn.execute(
                select(docs.body).where(
                    docs.namespace == self._space,
                    docs.key_hash == identity_hash(key),
                    docs.body.is_not(None),
                )
            )
            row = result.one_or_none()
        return None if row is None else decode_document(self.model, row[0])

    async def upsert(self, key: str, value: T, *, request_id: str | None = None) -> WriteReceipt:
        """Store one complete document. Use a stable request ID for retried operations.

        Args:
            key: Stable document identifier.
            value: Complete replacement object.
            request_id: Reuse on retry. Omit to generate a fresh ID.

        Returns:
            A receipt containing the request ID and the assigned document revision.

        Raises:
            ValueError: The replacement is None. Use delete for removals.
            RevisionConflict: A retained request ID refers to different records.
            StorageError: The document transaction failed. Retry with the same ID if the outcome
                is uncertain.
        """
        if value is None:
            raise ValueError("use delete for a tombstone")
        return await self._single(key, value, request_id)

    async def delete(self, key: str, *, request_id: str | None = None) -> WriteReceipt:
        """Keep a revisioned SQL NULL so lagging readers observe the removal.

        Args:
            key: Identifier to remove.
            request_id: Reuse on retry. Omit to generate a fresh ID.

        Returns:
            A receipt for the tombstone, including its assigned revision.

        Raises:
            RevisionConflict: A retained request ID refers to different records.
            StorageError: The document transaction failed. Retry with the same ID if the outcome
                is uncertain.
        """
        return await self._single(key, None, request_id)

    async def _single(self, key: str, value: T | None, request_id: str | None) -> WriteReceipt:
        return await self.write(
            self.request.model_validate(
                dict(
                    request_id=uuid4().hex if request_id is None else request_id,
                    records=(dict(key=key, value=value),),
                )
            )
        )

    async def write(self, batch: WriteRequest[T]) -> WriteReceipt:
        """Commit rows, ordered revisions and the deduplication receipt in one transaction.

        Args:
            batch: Ordered mutations with distinct keys and one stable request ID.

        Returns:
            The request ID and inclusive revision range. An identical retry returns the
            retained receipt without applying the batch again.

        Raises:
            ValueError: The batch is invalid or a document cannot round-trip as a supported JSON
                object.
            RevisionConflict: A retained request ID refers to different records.
            StorageError: The document transaction failed. Retry with the same ID if the outcome
                is uncertain.
        """
        # Single mutations and HTTP bodies already use the specialized request.
        # Every path still validates the serialized batch before reserving revisions.
        if type(batch) is not self.request:
            batch = self.request.model_validate(batch)
        data, encoded = _batch_identity(batch)
        values = [r["value"] for r in data["records"]]
        if any(v is not None and not isinstance(v, dict) for v in values):
            raise IdentityError("expected JSON object documents")
        validate_numbers(values, document=True)
        token = identity_hash(batch.request_id)
        digest = identity_hash(encoded)
        count = len(batch.records)
        try:
            async with self._db.begin() as conn:
                # Take the same counter lock for every producer before reading receipts.
                positions = await conn.run_sync(reserve_revisions, self._space, count)
                prior = (
                    await conn.execute(
                        select(_receipts.c.digest, _receipts.c.first_revision).where(
                            _receipts.c.namespace == self._space, _receipts.c.request_hash == token
                        )
                    )
                ).first()
                if prior is not None:
                    # Release the counter before replaying any legacy serializers.
                    await conn.rollback()
                    if prior.digest != digest and not _matches_legacy(batch, prior.digest):
                        raise RevisionConflict("request ID already used for another batch")
                    return WriteReceipt(
                        request_id=batch.request_id,
                        first=prior.first_revision,
                        last=prior.first_revision + count - 1,
                    )
                rows = [
                    dict(
                        namespace=self._space,
                        key_hash=identity_hash(record.key),
                        record_key=record.key,
                        revision=pos,
                        body=value,
                    )
                    for record, value, pos in zip(batch.records, values, positions, strict=True)
                ]
                await conn.execute(
                    delete(_documents).where(
                        _documents.c.namespace == self._space,
                        _documents.c.key_hash.in_([r["key_hash"] for r in rows]),
                    )
                )
                await conn.execute(_documents.insert(), rows)
                await conn.execute(
                    _receipts.insert().values(
                        namespace=self._space,
                        request_hash=token,
                        digest=digest,
                        first_revision=positions.start,
                    )
                )
        except SQLAlchemyError as exc:
            raise StorageError("document transaction failed") from exc
        return WriteReceipt(request_id=batch.request_id, first=positions.start, last=positions[-1])
