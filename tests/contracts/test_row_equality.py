"""Convergence when projected JSON types differ but Python values compare equal."""

import asyncio
from contextlib import closing
from unittest.mock import AsyncMock

import pytest
from pydantic import BaseModel, ConfigDict, Field

from projection_kit import Observation, Row, Scope
from projection_kit.contracts.errors import RevisionConflict
from projection_kit.contracts.identity import identity_data
from projection_kit.contracts.models import Snapshot
from projection_kit.ingestion.polling import SnapshotPoller
from projection_kit.publication.engine import Engine
from projection_kit.replica.sqlite import Replica
from projection_kit.storage.journal import Journal
from tests.support.merkle_reference import stored_root

pytestmark = pytest.mark.unit
SCOPE = Scope(reader="r", topics=frozenset({"team"}), policy_version="1")


class Record(BaseModel):
    fields: dict[str, bool | int]


def row(value: bool | int) -> Row[Record]:
    return Row[Record](
        key="T2", topics=SCOPE.topics, value=Record(fields={"flag": value, "other": 0})
    )


def edit(value: bool | int, revision: int) -> Observation[Record]:
    return Observation[Record](key="T2", row=row(value), revision=revision)


def test_type_change_reaches_durable_replay() -> None:
    with closing(Journal(Record)) as journal, closing(Replica(Record)) as replica:
        engine = Engine(journal)
        engine.apply([edit(True, 1)])
        replica.apply(engine.sync(SCOPE))
        assert engine.apply([edit(1, 2)]) == 1
        replica.apply(Engine(journal).sync(SCOPE, replica.cursor))
        result = replica.get("T2")
        assert result and type(result.value.fields["flag"]) is int
        assert stored_root(replica.db.execute("SELECT key,leaf_v1 FROM items")) == stored_root(
            journal.db.execute("SELECT key,leaf_v1 FROM current")
        )
        reordered = row(1)
        reordered.value.fields = {"other": 0, "flag": 1}
        assert engine.apply([Observation[Record](key="T2", row=reordered, revision=3)]) == 0


def test_same_revision_type_conflict() -> None:
    with closing(Journal(Record)) as journal:
        engine = Engine(journal)
        with pytest.raises(RevisionConflict):
            engine.apply([edit(1, 1), edit(True, 1), edit(0, 2)])
        engine.apply([edit(False, 1)])
        with pytest.raises(RevisionConflict):
            engine.apply([edit(0, 1)])
        assert engine.head == 1


def test_type_change_in_full_inventory() -> None:
    with closing(Journal(Record)) as journal:
        engine = Engine(journal)
        engine.apply([edit(True, 1)], mark=1)
        source = AsyncMock()
        source.fetch_snapshot.return_value = Snapshot[Record](revision=2, total=1, rows=(row(1),))
        assert asyncio.run(SnapshotPoller(engine, source).scan()) == 1


def test_unordered_field_retry_preserves_committed_representation() -> None:
    class Tagged(BaseModel):
        tags: dict[str, set[int]]
        steps: list[int]

    def change(revision: int, tags: list[int], steps: list[int]) -> Observation[Tagged]:
        value = Tagged(tags={"ids": set(tags)}, steps=steps)
        return Observation[Tagged](
            key="k", revision=revision, row=Row[Tagged](key="k", topics=SCOPE.topics, value=value)
        )

    with Journal(Tagged) as journal:
        engine = Engine(journal)
        original = change(1, [0, 8], [1, 2])
        retry = change(1, [8, 0], [1, 2])
        assert engine.apply([original, retry]) == 1
        stored = journal.db.execute("SELECT payload,leaf_v1 FROM current").fetchone()
        assert engine.apply([retry]) == 0
        snapshot = AsyncMock()
        assert retry.row is not None
        snapshot.fetch_snapshot.return_value = Snapshot[Tagged](
            revision=1, total=1, rows=(retry.row,)
        )
        assert asyncio.run(SnapshotPoller(engine, snapshot).scan()) == 0
        assert engine.apply([change(2, [8, 0], [1, 2])]) == 0
        assert journal.db.execute("SELECT payload,leaf_v1 FROM current").fetchone() == stored
        with pytest.raises(RevisionConflict):
            engine.apply([change(2, [8, 0], [2, 1])])
        assert engine.apply([change(3, [8, 0], [2, 1])]) == 1


def test_typed_extra_sets_are_compared_by_membership() -> None:
    class Flexible(BaseModel, extra="allow"):
        __pydantic_extra__: dict[str, set[int]]

    with Journal(Flexible) as journal:
        for tags in ([1, 9], [9, 1]):
            value = Flexible.model_validate({"tags": tags})
            record = Row[Flexible](key="a", topics=SCOPE.topics, value=value)
            journal.apply([Observation[Flexible](key="a", revision=1, row=record)])
        assert journal.head == 1


def test_aliased_set_matches_actual_dump_policy() -> None:
    class Tagged(BaseModel):
        model_config = ConfigDict(serialize_by_alias=True, populate_by_name=True)
        labels: set[int] = Field(alias="tags")

    first = Tagged.model_validate({"tags": [1, 9]})
    retry = Tagged.model_validate({"tags": [9, 1]})
    assert identity_data(first) == identity_data(retry)


def test_equal_instants_with_distinct_wire_offsets_are_edits() -> None:
    from datetime import datetime

    class Event(BaseModel):
        when: datetime

    def observed(revision: int, iso: str) -> Observation[Event]:
        value = Event(when=datetime.fromisoformat(iso))
        event = Row[Event](key="event", topics=SCOPE.topics, value=value)
        return Observation[Event](key=event.key, revision=revision, row=event)

    with Journal(Event) as journal:
        engine = Engine(journal)
        engine.apply([observed(1, "2026-12-01T12:00:00+00:00")])
        assert engine.apply([observed(2, "2026-12-01T07:00:00-05:00")]) == 1


def test_repeated_wall_clock_hour_round_trips_as_two_instants() -> None:
    from datetime import datetime
    from zoneinfo import ZoneInfo

    class Event(BaseModel):
        when: datetime

    with Journal(Event) as journal:
        engine = Engine(journal)
        first = datetime(2026, 11, 1, 1, 10, tzinfo=ZoneInfo("America/New_York"))
        for fold in (0, 1):
            instant = first.replace(fold=fold)
            event = Row[Event](key="event", topics=SCOPE.topics, value=Event(when=instant))
            change = Observation[Event](key=event.key, revision=fold + 1, row=event)
            assert engine.apply([change]) == 1
            assert engine.apply([change]) == 0
            restored = engine.sync(SCOPE).upserts[0].value.when
            assert restored.timestamp() == instant.timestamp()


def test_nested_dataclass_cannot_hide_serialization_loss() -> None:
    from dataclasses import dataclass, field
    from typing import Annotated

    from projection_kit.contracts.models import Contracts
    from projection_kit.replica.group import query_data

    @dataclass
    class Details:
        state: Annotated[str, Field(exclude=True)] = field(default="default", compare=False)

    class Item(BaseModel):
        details: Details

    item = Item(details=Details("changed"))
    entry = Row[Item](key="a", topics=SCOPE.topics, value=item)
    with pytest.raises(ValueError, match="round-trip"):
        Contracts(Item).encode(entry)
    with pytest.raises(ValueError, match="round-trip"):
        query_data(item)


@pytest.mark.parametrize("fold", [0, 1])
def test_repeated_hour_in_unordered_values(fold: int) -> None:
    from dataclasses import dataclass
    from datetime import datetime
    from zoneinfo import ZoneInfo

    from projection_kit.contracts.identity import same_value
    from projection_kit.contracts.models import Contracts

    @dataclass(frozen=True)
    class Meeting:
        start: datetime

    class Event(BaseModel):
        meetings: frozenset[Meeting]
        times: frozenset[datetime]
        labels: dict[datetime, str]

    instant = datetime(2026, 11, 1, 1, 30, fold=fold, tzinfo=ZoneInfo("America/New_York"))
    value = Event(
        meetings=frozenset({Meeting(instant)}), times=frozenset({instant}), labels={instant: "a"}
    )
    entry = Row[Event](key="a", topics=SCOPE.topics, value=value)
    _, restored = Contracts(Event).encode(entry)
    assert same_value(restored.value, value)
    assert not same_value(value.times, frozenset({instant.replace(fold=1 - fold)}))
    assert not same_value(value.labels, {instant.replace(fold=1 - fold): "a"})
    assert not same_value(value.meetings, frozenset({Meeting(instant.replace(fold=1 - fold))}))

    # ZoneInfo and a fixed offset can be distinct Python keys with identical JSON.
    fixed = datetime.fromisoformat(instant.isoformat())
    meetings = frozenset({Meeting(instant), Meeting(fixed)})
    assert len(meetings) == 2
    ambiguous = value.model_copy(update={"meetings": meetings})
    with pytest.raises(ValueError, match="round-trip"):
        Contracts(Event).encode(Row[Event](key="a", topics=SCOPE.topics, value=ambiguous))
