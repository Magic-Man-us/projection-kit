import asyncio
import os
from pathlib import Path
from typing import Self
from uuid import uuid4

import pytest
from pydantic import (
    BaseModel,
    Field,
    Json,
    JsonValue,
    ValidationError,
    ValidationInfo,
    model_validator,
)
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from projection_kit.contracts.errors import RevisionConflict
from projection_kit.documents.models import Mutation, PruneResult, RetentionPolicy, WriteRequest
from projection_kit.documents.repository import DocumentRepository
from projection_kit.ingestion.feed import Revision

pytestmark = pytest.mark.integration


class Build(BaseModel):
    status: str


@pytest.mark.parametrize(
    "variable",
    [
        None,
        pytest.param("PG_TEST_URL", marks=pytest.mark.database),
        pytest.param("MYSQL_TEST_URL", marks=pytest.mark.database),
    ],
)
def test_documents(variable: str | None, tmp_path: Path) -> None:
    url = os.getenv(variable) if variable else f"sqlite+aiosqlite:///{tmp_path}/source.db"
    if not url:
        pytest.skip("requires disposable server")
    asyncio.run(exercise(url))


class MixedDocument(BaseModel):
    source: int = Field(default=0, alias="sourceId")
    result: int = Field(default=0, serialization_alias="resultId")


async def check_mixed_batch(db: AsyncEngine) -> None:
    repo = DocumentRepository(MixedDocument, db, partition=uuid4().hex, collection="mixed")
    await repo.install()
    first = Mutation[MixedDocument](key="a", value=MixedDocument(sourceId=1))
    second = Mutation[MixedDocument](key="b", value=MixedDocument(result=2))
    deletion = Mutation[MixedDocument](key="c", value=None)
    invalid = Mutation[MixedDocument](key="b", value=MixedDocument(sourceId=1, result=2))
    with pytest.raises(ValueError, match="round-trip"):
        await repo.write(repo.request(request_id="batch", records=(first, invalid)))
    assert await repo.get("a") is None
    batch = repo.request(request_id="batch", records=(first, second, deletion))
    receipt = await repo.write(batch)
    assert (receipt.first, receipt.last) == (1, 3)
    assert await repo.write(batch) == receipt
    assert await repo.get("a") == first.value
    assert await repo.get("b") == second.value
    async with db.connect() as reader:
        page = await repo.source(reader).read_after(0, 3)
        assert [r.value for r in page] == [first.value, second.value, None]
    with pytest.raises(RevisionConflict):
        await repo.write(repo.request(request_id="batch", records=(second, first, deletion)))


async def check_numeric_storage(db: AsyncEngine) -> None:
    class Document(BaseModel):
        data: list[JsonValue]

    repo = DocumentRepository(Document, db, partition=uuid4().hex, collection="numbers")
    await repo.install()
    limits = Document(data=[-(2**63), 2**63 - 1, True, 1.0, 1.25e-9, 9999999999999998.0])
    await repo.upsert("a", limits)
    for n in (2**63, -(2**63) - 1, 2**64 + 1, 1e16, -1e16, 1e20):
        batch = repo.request(
            request_id="retry",
            records=(
                Mutation[Document](key="a", value=None),
                Mutation[Document](key="b", value=Document(data=[{"nested": n}])),
            ),
        )
        with pytest.raises(ValueError, match="numeric range"):
            await repo.write(batch)
    assert await repo.get("b") is None
    result = await repo.get("a")
    async with db.connect() as reader:
        (revision,) = await repo.source(reader).read_after(0, 2)
    for stored in (result, revision.value):
        assert stored == limits
        assert [type(v) for v in stored.data] == [type(v) for v in limits.data]
    receipt = await repo.upsert("b", limits, request_id="retry")
    assert receipt.first == 2
    assert await repo.upsert("b", limits, request_id="retry") == receipt


async def exercise(url: str) -> None:
    db = create_async_engine(url)
    try:
        await check_numeric_storage(db)
        await check_mixed_batch(db)
        partition = uuid4().hex
        repo = DocumentRepository(Build, db, partition=partition, collection="builds")
        other = DocumentRepository(Build, db, partition=partition, collection="other")
        await repo.install()
        await other.install()
        await repo.install()
        row = Build(status="passed")
        operations = (Mutation(key="a", value=row), Mutation(key="A", value=Build(status="待機")))
        body = WriteRequest[Build](request_id="one", records=operations)
        with pytest.raises(ValidationError):
            WriteRequest[Build](request_id="bad", records=operations * 2)
        first, second = await asyncio.gather(repo.write(body), repo.write(body))
        assert first == second
        assert (first.first, first.last) == (1, 2)
        with pytest.raises(RevisionConflict):
            await repo.delete("a", request_id="one")
        assert await repo.get("a") == row and await other.get("a") is None
        assert await repo.get("A") == Build(status="待機")
        async with db.connect() as reader:
            source = repo.source(reader)
            page = await source.read_after(0, 1)
            assert len(page) == 1 and page[0].value == row
            assert (await source.read_after(1, 1))[0].key == "A"
            if db.dialect.name == "postgresql":
                async with reader.begin():
                    assert (
                        await reader.scalar(
                            text("SELECT pg_typeof(body)::text FROM pk_documents LIMIT 1")
                        )
                        == "jsonb"
                    )
            assert (await repo.delete("a")).first == 3
            assert await repo.get("a") is None
            (tombstone,) = await source.read_after(2, 100)
            assert tombstone.key == "a" and tombstone.value is None
            assert await repo.write(body) == first
            assert await repo.get("a") is None
            assert (await repo.upsert("a", row)).first == 4
            await repo.delete("A", request_id="five")
            await repo.delete("missing", request_id="six")
            await other.delete("keep", request_id="one")
            policy = RetentionPolicy(
                consumers=frozenset({"fast", "slow"}), keep_receipts=2, batch_size=1
            )
            for marks in ({"fast": 6}, {"slow": -1, "fast": 6}, {"fast": 7, "slow": 5}):
                with pytest.raises(ValueError):
                    await repo.prune(policy, checkpoints=marks)
            assert await repo.write(body) == first
            assert await repo.prune(policy, checkpoints={"fast": 6, "slow": 4}) == PruneResult(
                tombstones=0, receipts=1
            )
            assert await repo.prune(policy, checkpoints={"fast": 6, "slow": 5}) == PruneResult(
                tombstones=1, receipts=1
            )
            assert [r.key for r in await source.read_after(0, 10)] == ["a", "missing"]
            assert await repo.prune(policy, checkpoints={"fast": 6, "slow": 6}) == PruneResult(
                tombstones=1, receipts=1
            )
            assert await repo.prune(policy, checkpoints={"fast": 6, "slow": 6}) == PruneResult(
                tombstones=0, receipts=0
            )
            assert await repo.get("a") == row
            assert (await repo.delete("A", request_id="five")).first == 5
            assert (await other.delete("keep", request_id="one")).first == 1
            assert (await other.source(reader).read_after(0, 10))[0].key == "keep"
            assert (await repo.write(body)).first == 7
    finally:
        await db.dispose()


def test_strict_json_roundtrip_and_rollback(tmp_path: Path) -> None:
    from uuid import UUID

    from projection_kit.contracts.errors import StorageError
    from projection_kit.contracts.models import Contract

    class Artifact(Contract):
        job: UUID
        tags: tuple[str, ...]

    async def check() -> None:
        db = create_async_engine(f"sqlite+aiosqlite:///{tmp_path}/strict.db")
        try:
            repo = DocumentRepository(Artifact, db, partition="a", collection="jobs")
            await repo.install()
            value = Artifact(job=uuid4(), tags=("ci", "test"))
            await repo.upsert("a", value)
            async with db.connect() as reader:
                (row,) = await repo.source(reader).read_after(0, 1)
                assert row.value == value == await repo.get("a")
            async with db.begin() as conn:
                await conn.execute(
                    text(
                        "CREATE TRIGGER fail BEFORE INSERT ON pk_document_receipts "
                        "BEGIN SELECT RAISE(ABORT, 'failed'); END"
                    )
                )
            with pytest.raises(StorageError):
                await repo.delete("a", request_id="delete")
            assert await repo.get("a") == value
            async with db.begin() as conn:
                await conn.execute(text("DROP TRIGGER fail"))
                await conn.execute(text("UPDATE pk_documents SET body = 'null'"))
            with pytest.raises(ValueError, match="JSON null"):
                await repo.get("a")
            assert (await repo.delete("a", request_id="delete")).first == 2
            assert await repo.prune(RetentionPolicy()) == PruneResult(tombstones=0, receipts=0)
            async with db.begin() as conn:
                await conn.execute(
                    text(
                        "CREATE TRIGGER reject_prune BEFORE DELETE ON pk_document_receipts "
                        "BEGIN SELECT RAISE(ABORT, 'failed'); END"
                    )
                )
            policy = RetentionPolicy(consumers=frozenset({"feed"}), keep_receipts=1)
            with pytest.raises(StorageError):
                await repo.prune(policy, checkpoints={"feed": 2})
            async with db.connect() as reader:
                (deleted,) = await repo.source(reader).read_after(1, 1)
                assert deleted.value is None
            assert await repo.prune(
                RetentionPolicy(consumers=policy.consumers), checkpoints={"feed": 2}
            ) == PruneResult(tombstones=1, receipts=0)
            assert (await repo.delete("a", request_id="delete")).first == 2
        finally:
            await db.dispose()

    asyncio.run(check())


@pytest.mark.parametrize("case", ["aliases", "nested", "json"])
def test_document_retry_across_hash_seeds(tmp_path: Path, case: str) -> None:
    import subprocess
    import sys

    code = """
import asyncio
import sys
from dataclasses import dataclass
from pydantic import BaseModel, ConfigDict, Field, Json, with_config
from sqlalchemy.ext.asyncio import create_async_engine
from projection_kit.replica.group import query_data
from projection_kit.documents.repository import DocumentRepository

@dataclass(frozen=True)
class Group:
    tags: frozenset[str]

class Build(BaseModel):
    model_config = ConfigDict(alias_generator=str.upper)
    group: Group
    teams: frozenset[str]
    members: dict[int, frozenset[str]]

@dataclass
class Labels:
    tags: set[str] = Field(alias="labels")

@with_config(ConfigDict(serialize_by_alias=True))
@dataclass
class Details:
    group: Labels

class Nested(BaseModel):
    details: Details

class Embedded(BaseModel):
    tags: Json[set[str]]
    stages: Json[list[str]]

def document(case):
    if case == "json":
        return Embedded(tags='["a","b","c","d"]', stages='["test","build"]')
    if case == "nested":
        return Nested.model_validate({"details": {"group": {"labels": ["a", "b", "c", "d"]}}})
    teams = frozenset(["abc", "def", "ghi", "jkl"])
    tags = frozenset({"red", "green", "blue", "alpha", "beta"})
    value = Build(GROUP=Group(tags), TEAMS=teams, MEMBERS={42: teams})
    tag_key, = value.model_dump(mode="json", by_alias=True)["GROUP"]
    assert query_data(value).root["GROUP"] == {tag_key: sorted(tags)}
    return value

async def main():
    db = create_async_engine("sqlite+aiosqlite:///" + sys.argv[1])
    try:
        value = document(sys.argv[2])
        repo = DocumentRepository(type(value), db, partition="test", collection="builds")
        await repo.install()
        receipt = await repo.upsert("one", value, request_id="retry")
        assert await repo.get("one") == value
        if isinstance(value, Embedded):
            assert value.stages == ["test", "build"]
        print(receipt.first)
    finally:
        await db.dispose()

asyncio.run(main())
"""
    for seed in ("1", "2"):
        assert (
            subprocess.check_output(
                [sys.executable, "-c", code, str(tmp_path / "retry.db"), case],
                env={**os.environ, "PYTHONHASHSEED": seed},
                timeout=15,
            ).strip()
            == b"1"
        )


@pytest.mark.parametrize("native", [[9, 2], [2, 9]], ids=["raw", "partially-sorted"])
def test_noncanonical_receipt_rejects_retry_without_writes(native: list[int]) -> None:
    from projection_kit.contracts.identity import encode_identity, identity_hash

    class Mixed(BaseModel):
        native: set[int]
        embedded: Json[set[int]]

    async def check() -> None:
        db = create_async_engine("sqlite+aiosqlite://")
        try:
            repo = DocumentRepository(Mixed, db, partition="test", collection="mixed")
            await repo.install()
            value = Mixed.model_validate_json('{"native":[9,2],"embedded":"[9,2]"}')
            receipt = await repo.upsert("one", value, request_id="same")
            assert await repo.upsert("one", value, request_id="same") == receipt
            changed = value.model_copy(update={"embedded": value.embedded | {3}})
            with pytest.raises(RevisionConflict):
                await repo.upsert("one", changed, request_id="same")

            # An unordered set in a JSON string also has to be canonical.
            record = {"key": "one", "value": {"native": native, "embedded": "[9,2]"}}
            digest = identity_hash(encode_identity({"request_id": "same", "records": [record]}))
            async with db.begin() as conn:
                await conn.execute(
                    text("UPDATE pk_document_receipts SET digest=:digest"), {"digest": digest}
                )
            with pytest.raises(RevisionConflict):
                await repo.upsert("one", value, request_id="same")
            async with db.connect() as conn:
                stored = await conn.scalar(text("SELECT digest FROM pk_document_receipts"))
                assert stored == digest
            assert await repo.get("one") == value
            assert (await repo.upsert("two", value)).first == receipt.last + 1
        finally:
            await db.dispose()

    asyncio.run(check())


def test_reordering_list_fields_conflicts_with_retained_receipt() -> None:
    class OrderedBuild(BaseModel):
        stages: list[str]
        tags: frozenset[str]

    async def check() -> None:
        db = create_async_engine("sqlite+aiosqlite://")
        try:
            repo = DocumentRepository(OrderedBuild, db, partition="tenant", collection="builds")
            await repo.install()
            value = OrderedBuild(stages=["build", "test"], tags=frozenset({"ci", "prod", "dev"}))
            original = await repo.upsert("one", value, request_id="same")
            assert await repo.upsert("one", value, request_id="same") == original
            with pytest.raises(RevisionConflict):
                await repo.upsert(
                    "one",
                    value.model_copy(update={"stages": ["test", "build"]}),
                    request_id="same",
                )
            assert await repo.get("one") == value
        finally:
            await db.dispose()

    asyncio.run(check())


def test_retried_upsert_preserves_caller_and_revision() -> None:
    class Item(BaseModel):
        name: str

        @model_validator(mode="after")
        def normalize(self, info: ValidationInfo) -> Self:
            if info.mode == "python":
                self.name = "src/" + self.name
            return self

    async def check() -> None:
        db = create_async_engine("sqlite+aiosqlite://")
        try:
            repo = DocumentRepository(Item, db, partition="test", collection="items")
            await repo.install()
            item = Item(name="a")
            first = await repo.upsert("a", item, request_id="same")
            assert await repo.upsert("a", item, request_id="same") == first
            assert Revision[Item](key="a", revision=first.first, value=item).value is item
            assert item.name == "src/a" and await repo.get("a") == item
        finally:
            await db.dispose()

    asyncio.run(check())


def test_bare_document_model_rejected_at_registration() -> None:
    from unittest.mock import Mock

    from sqlalchemy import column, true
    from sqlalchemy.ext.asyncio import AsyncConnection

    from projection_kit.ingestion.inventory import DatabaseSource, InventoryColumns

    with pytest.raises(TypeError, match="concrete"):
        DocumentRepository(BaseModel, Mock(spec=AsyncEngine), partition="a", collection="tickets")
    with pytest.raises(TypeError, match="concrete"):
        DatabaseSource(
            BaseModel,
            Mock(spec=AsyncConnection),
            InventoryColumns(column("key"), column("revision"), column("body")),
            true(),
        )


def test_alias_only_document_and_key_validation() -> None:
    from unittest.mock import patch

    class Aliased(BaseModel):
        status: str = Field(alias="wireStatus")

    async def check() -> None:
        db = create_async_engine("sqlite+aiosqlite://")
        try:
            repo = DocumentRepository(Aliased, db, partition="tenant", collection="builds")
            await repo.install()
            with pytest.raises(ValidationError):
                await repo.get("")
            value = Aliased(wireStatus="ok")
            with patch.object(
                repo.request, "model_validate", wraps=repo.request.model_validate
            ) as validate:
                first = await repo.upsert("a", value, request_id="retry")
                validate.assert_called_once()
            assert await repo.upsert("a", value, request_id="retry") == first
            assert await repo.get("a") == value
            async with db.connect() as reader:
                assert (await repo.source(reader).read_after(0, 1))[0].value == value
        finally:
            await db.dispose()

    asyncio.run(check())


def test_receipt_at_final_position() -> None:
    from projection_kit.contracts.errors import StorageError
    from projection_kit.ingestion.inventory import revision_counters

    async def check() -> None:
        db = create_async_engine("sqlite+aiosqlite://")
        try:
            repo = DocumentRepository(Build, db, partition="last", collection="builds")
            await repo.install()
            async with db.begin() as conn:
                await conn.execute(revision_counters.update().values(position=2**63 - 2))
            record = Build(status="done")
            receipt = await repo.upsert("a", record, request_id="final")
            assert receipt.last == 2**63 - 1
            assert await repo.upsert("a", record, request_id="final") == receipt
            with pytest.raises(StorageError, match="exhausted"):
                await repo.delete("a", request_id="next")
            assert await repo.get("a") == record
        finally:
            await db.dispose()

    asyncio.run(check())
