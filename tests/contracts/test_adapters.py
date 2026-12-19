import asyncio
from pathlib import Path

import pytest
from pydantic import AliasChoices, BaseModel, Field, ValidationError
from sqlalchemy.ext.asyncio import create_async_engine

from projection_kit import Page, Scope, Settings, SQLite, open_projection
from projection_kit.contracts.adapters import ModelAdapter
from projection_kit.contracts.models import Snapshot
from projection_kit.documents.repository import DocumentRepository
from projection_kit.ingestion.feed import ChangeFeed
from projection_kit.ingestion.polling import RequestSource, SnapshotPoller

pytestmark = pytest.mark.integration
scope = Scope(reader="worker", topics=frozenset({"team"}), policy_version="1")


class Record(BaseModel):
    id: str
    state: str
    private: str = "secret"


class Summary(BaseModel):
    status: str = Field(validation_alias=AliasChoices("state", "status"))


def mapping() -> ModelAdapter[Record, Summary]:
    return ModelAdapter(
        source=Record, target=Summary, key=lambda x: x.id, topics=lambda x: {"team"}
    )


def test_revision_is_metadata() -> None:
    item = Record(id="a", state="pending")
    adapter = mapping()
    with pytest.raises(ValueError, match="revision"):
        adapter.adapt(item)
    obs = adapter.adapt(item, revision=0)
    assert obs.row and obs.row.value.status == "pending"
    assert "secret" not in obs.model_dump_json()
    with pytest.raises(ValidationError):
        adapter.adapt(item, revision=-1)
    direct = ModelAdapter(
        source=Record, key=lambda x: x.id, topics=lambda x: {"team"}, revision=lambda x: 2
    )
    assert direct.row(item).value is item
    with pytest.raises(ValueError, match="revision"):
        direct.adapt(item, revision=4)
    with pytest.raises(TypeError):
        mapping().row(Summary(state="bad"))  # type: ignore[arg-type]


def test_typed_page_and_snapshot() -> None:
    class Reply(BaseModel):
        records: list[Record]
        position: int

    class Request(BaseModel):
        start: int

    item = Record(id="a", state="ready")
    adapter = ModelAdapter(
        source=Record,
        target=Summary,
        key=lambda x: x.id,
        topics=lambda x: {"team"},
        transform=lambda x: Summary(state=x.state.upper()),
    )

    async def send(request: Request) -> Reply:
        return Reply(records=[item], position=request.start + 1)

    sdk = RequestSource(
        request=lambda start, end, token: Request(start=start),
        send=send,
        response=Reply,
        page=lambda result: Page[Summary](
            observations=tuple(adapter.adapt(x, revision=result.position) for x in result.records)
        ),
    )

    class Inventory:
        async def fetch_snapshot(self) -> Snapshot[Summary]:
            return Snapshot[Summary](revision=2, total=1, rows=(adapter.row(item),))

    async def run() -> None:
        async with open_projection(Summary) as writer:
            page = await sdk.fetch(0, 10, None)
            assert await writer.commit(page.observations) == 1
            assert await SnapshotPoller(writer, Inventory()).scan() == 0
            assert (await writer.collect(scope)).upserts[0].value.status == "READY"

    asyncio.run(run())


def test_unversioned_record_retry_delete_and_restart(tmp_path: Path) -> None:
    async def run() -> None:
        config = Settings(backend=SQLite(path=str(tmp_path / "projection.db")))
        adapter = mapping()
        for step in range(2):
            db = create_async_engine(f"sqlite+aiosqlite:///{tmp_path}/source.db")
            try:
                docs = DocumentRepository(Record, db, partition="tenant", collection="records")
                await docs.install()
                receipt = await docs.upsert("a", Record(id="a", state="new"), request_id="create")
                assert receipt.first == 1
                async with db.connect() as reader, open_projection(Summary, config) as writer:
                    feed = ChangeFeed(
                        writer, docs.source(reader), lambda key, value: adapter.row(value)
                    )
                    assert await feed.drain() == 1 - step
                    if step:
                        assert (await docs.delete("a", request_id="remove")).first == 2
                        assert await feed.drain() == 1
                        assert not (await writer.collect(scope)).upserts
            finally:
                await db.dispose()

    asyncio.run(run())


def test_adapter_preserves_journal_order_and_checks_metadata() -> None:
    from projection_kit.contracts.errors import RevisionConflict

    item = Record(id="a", state="old")
    adapter = mapping()
    other = item.model_copy(update={"state": "new"})
    with pytest.raises(ValidationError):
        adapter.row(item.model_copy(update={"id": ""}))
    with pytest.raises(TypeError, match="topics"):
        ModelAdapter(source=Record, key=lambda x: x.id, topics=lambda x: "team").row(item)  # type: ignore[arg-type,return-value]
    with pytest.raises(TypeError, match="target"):
        ModelAdapter(
            source=Record,
            target=Summary,
            key=lambda x: x.id,
            topics=lambda x: {"team"},
            transform=lambda x: x,  # type: ignore[arg-type,return-value]
        ).row(item)

    async def run() -> None:
        async with open_projection(Summary) as writer:
            assert await writer.commit([adapter.adapt(other, revision=2)]) == 1
            for incoming in (adapter.adapt(other, revision=2), adapter.adapt(item, revision=1)):
                assert await writer.commit([incoming]) == 0
            with pytest.raises(RevisionConflict):
                await writer.commit([adapter.adapt(item, revision=2)])
            assert (await writer.collect(scope)).upserts[0].value.status == "new"

    asyncio.run(run())


def test_alias_falls_back_to_name_without_overriding_explicit_input() -> None:
    class Output(BaseModel):
        status: str = Field("unknown", alias="displayStatus")

    class Input(BaseModel):
        status: str

    class Both(Input):
        displayStatus: str

    adapter = ModelAdapter(
        source=Input, target=Output, key=lambda x: "k", topics=lambda x: {"team"}
    )
    for status in ("open", "closed"):
        assert adapter.row(Input(status=status)).value.status == status
    assert adapter.row(Both(status="old", displayStatus="new")).value.status == "new"


def test_public_parent_revalidated_without_subclass_fields() -> None:
    class Public(BaseModel):
        status: str

    class Private(Public):
        internal: str

    item = Private(status="ok", internal="secret")
    mapper = ModelAdapter(
        source=Private, target=Public, key=lambda x: "k", topics=lambda x: {"team"}
    )
    result = mapper.row(item).value
    assert type(result) is Public
    assert result.model_dump() == {"status": "ok"}
    assert item.internal == "secret"


def test_inherited_alias_property_and_computed_field_survive_name_fallback() -> None:
    from pydantic import computed_field

    class Public(BaseModel):
        status: str = Field("missing", alias="displayStatus")
        summary: str = "missing"

    class Private(Public):
        internal: str

        @property
        def displayStatus(self) -> str:
            return self.status.upper()

    class Raw(BaseModel):
        status: str

        @computed_field
        def summary(self) -> str:
            return f"computed {self.status}"

    parent = ModelAdapter(source=Private, target=Public, key=lambda x: "a", topics=lambda x: {"t"})
    private = Private(displayStatus="open", summary="valid", internal="secret")
    assert parent.row(private).value.model_dump() == {"status": "OPEN", "summary": "valid"}
    mapper = ModelAdapter(source=Raw, target=Public, key=lambda x: "a", topics=lambda x: {"t"})
    assert mapper.row(Raw(status="open")).value.model_dump() == {
        "status": "open",
        "summary": "computed open",
    }


def test_nested_validation_cannot_mutate_the_source() -> None:
    from typing import Self

    from pydantic import model_validator

    class Child(BaseModel):
        count: int

        @model_validator(mode="after")
        def increment(self) -> Self:
            self.count += 1
            return self

    class Public(BaseModel):
        child: Child

    class Private(Public):
        pass

    class Independent(BaseModel):
        child: Child

    for source in (Private, Independent):
        item = source(child=Child(count=0))
        mapper = ModelAdapter(
            source=source, target=Public, key=lambda _: "k", topics=lambda _: {"t"}
        )
        before = item.child.count
        first = mapper.row(item).value
        assert item.child.count == before
        assert first.child is not item.child
        assert mapper.row(item).value == first


def test_private_sdk_handles_survive_mapping_and_delta_isolation() -> None:
    from threading import Lock

    from pydantic import PrivateAttr

    class Metadata(BaseModel):
        labels: list[str]
        _lock: object = PrivateAttr(default_factory=Lock)

    class Source(BaseModel):
        items: list[Metadata]

    class Report(BaseModel):
        items: list[Metadata]

    async def run() -> None:
        adapter = ModelAdapter(
            source=Source, target=Report, key=lambda _: "k", topics=lambda _: {"team"}
        )
        source = Source(items=[Metadata(labels=["open"])])
        observation = adapter.adapt(source, revision=1)
        assert observation.row is not None
        mapped = observation.row.value.items[0]
        assert mapped._lock is not source.items[0]._lock
        source.items[0].labels.clear()
        assert mapped.labels == ["open"]
        async with open_projection(Report) as writer:
            start = (await writer.collect(scope)).through
            await writer.commit([observation])
            frame = await writer.collect(scope, start)
            assert frame.start == start.seq
            frame.upserts[0].value.items[0].labels.clear()
            again = await writer.collect(scope, start)
            assert again.upserts[0].value.items[0].labels == ["open"]

    asyncio.run(run())


def test_mapping_rejects_lossy_reconstruction() -> None:
    from threading import Lock

    from pydantic import PrivateAttr

    class Item(BaseModel):
        count: int
        _lock: object = PrivateAttr(default_factory=Lock)

        def model_post_init(self, context: object) -> None:
            self.count += 1

    class Input(BaseModel):
        item: Item

    class Output(BaseModel):
        item: Item

    source = Input(item=Item(count=0))
    mapper = ModelAdapter(source=Input, target=Output, key=lambda _: "k", topics=lambda _: {"team"})
    with pytest.raises(ValidationError, match="cannot copy model without changing"):
        mapper.row(source)
    assert source.item.count == 1
