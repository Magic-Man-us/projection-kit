from contextlib import closing
from typing import Literal

import pytest

from examples.tickets import Ticket, edit
from projection_kit import Scope
from projection_kit.contracts.catalog import Catalog, FilterField, Operator
from projection_kit.publication.engine import Engine
from projection_kit.query.compiler import compile_view
from projection_kit.query.models import Group, Predicate, Scalar, View
from projection_kit.query.sqlite import read
from projection_kit.replica.sqlite import Replica
from projection_kit.storage.journal import Journal

pytestmark = pytest.mark.integration


def test_literal_search_and_stable_sort() -> None:
    catalog = Catalog(
        fields=(
            FilterField(key="status", label="Status", kind="string", operators=("eq", "contains")),
        )
    )
    with closing(Journal(Ticket)) as journal, closing(Replica(Ticket)) as replica:
        engine = Engine(journal)
        engine.apply([edit("b", 1, "x%"), edit("a", 1, "x%"), edit("c", 1, "xxx")])
        replica.apply(
            engine.sync(Scope(reader="reader", policy_version="1", topics=frozenset({"payments"})))
        )
        view = View(
            filter=Predicate(field="status", op="contains", value="%"), sort="status", offset=1
        )
        assert [r.key for r in read(replica, catalog, view)] == ["b"]


def test_nested_predicates_and_rejections() -> None:
    catalog = Catalog(
        fields=(
            FilterField(
                key="status", label="Status", kind="string", operators=("in", "is_null", "ne")
            ),
            FilterField(
                key="count", label="Count", kind="number", operators=("gt", "gte", "lt", "lte")
            ),
            FilterField(key="enabled", label="Enabled", kind="boolean", operators=("eq",)),
        )
    )
    attack = "x' OR 1=1--"
    group = Group(
        op="or",
        terms=(
            Predicate(field="status", op="in", value=(attack, "a")),
            Group(
                op="and",
                terms=(
                    Predicate(field="count", op="gt", value=2),
                    Predicate(field="enabled", op="eq", value=True),
                ),
            ),
        ),
    )
    view = View(filter=group, sort="count", direction="desc", limit=7)
    sql, args = compile_view(catalog, View.model_validate_json(view.model_dump_json()))
    assert attack not in sql and args == [attack, "a", 2, True, 7, 0]
    assert "DESC, key" in sql and " OR " in sql and " AND " in sql
    invalid: list[Predicate | Group] = [
        Predicate(field="enabled", op="eq", value=1),
        Predicate(field="count", op="lt", value=False),
        Predicate(field="count", op="contains", value="a"),
        Predicate(field="unknown", op="is_null"),
        Group(op="or", terms=group.terms * 64),
    ]
    for term in invalid:
        with pytest.raises(ValueError):
            compile_view(catalog, View(filter=term))
    with pytest.raises(ValueError):
        compile_view(catalog, View(sort="count' --"))
    for bad in (
        {"limit": 0},
        {"offset": -1},
        {"direction": "desc, 1"},
        {"filter": {"field": "status", "op": "in", "value": "x"}},
    ):
        with pytest.raises(ValueError):
            View.model_validate(bad)


def test_catalog_index_plan_and_lifecycle() -> None:
    from projection_kit.query.sqlite import configure_indexes

    catalog = Catalog(
        fields=(FilterField(key="status", label="Status", kind="string", operators=("eq",)),)
    )
    view = View(filter=Predicate(field="status", op="eq", value="rare"))
    sql, params = compile_view(catalog, view)
    with closing(Replica(Ticket)) as replica, closing(Journal(Ticket)) as journal:
        engine = Engine(journal)
        grant = Scope(reader="x", policy_version="1", topics=frozenset({"payments"}))
        engine.apply([edit("a", 1, "rare"), edit("b", 1, "new")])
        replica.apply(engine.sync(grant))
        replica.db.execute("CREATE INDEX custom ON items(key)")
        configure_indexes(replica, catalog, ("status",))
        plan = list(replica.db.execute("EXPLAIN QUERY PLAN " + sql, params))
        assert any("SEARCH items USING INDEX pk_field_" in row[-1] for row in plan)
        assert [r.key for r in read(replica, catalog, view)] == ["a"]
        for invalid in (("status", "status"), ("status' --",)):
            with pytest.raises(ValueError):
                configure_indexes(replica, catalog, invalid)
        engine.apply([edit("a", 2, "done"), edit("b", 2, "rare")])
        replica.apply(engine.sync(grant, replica.cursor))
        assert [r.key for r in read(replica, catalog, view)] == ["b"]
        configure_indexes(replica, catalog, ())
        assert {r[1] for r in replica.db.execute("PRAGMA index_list(items)")} == {
            "custom",
            "repair_range",
            "sqlite_autoindex_items_1",
        }


@pytest.mark.parametrize(
    ("kind", "op", "value", "expected"),
    [
        ("boolean", "eq", True, ["bool"]),
        ("number", "in", (1,), ["number"]),
        ("number", "gt", 0, ["number"]),
        ("string", "contains", "1", ["text"]),
    ],
)
def test_mixed_json_types(
    kind: Literal["boolean", "number", "string"],
    op: Operator,
    value: Scalar | tuple[Scalar, ...],
    expected: list[str],
) -> None:
    import json

    from projection_kit.contracts.catalog import LocalIndex
    from projection_kit.query.sqlite import configure_indexes

    catalog = Catalog(
        fields=(
            FilterField(key="mixed", label="Mixed", kind=kind, operators=(op,)),
            FilterField(key="rank", label="Rank", kind="number", operators=("eq",)),
        )
    )
    view = View(filter=Predicate(field="mixed", op=op, value=value))
    sql, args = compile_view(catalog, view)
    with closing(Replica(Ticket)) as replica:
        for key, raw in (("bool", True), ("number", 1), ("text", "1"), ("array", [1])):
            payload = json.dumps({"key": key, "value": {"mixed": raw}})
            replica.db.execute("INSERT INTO items(key,payload) VALUES(?,?)", (key, payload))
        replica.db.commit()
        for indexes in ((), (LocalIndex(fields=("mixed", "rank")),)):
            configure_indexes(replica, catalog, indexes)
            assert [json.loads(r[0])["key"] for r in replica.db.execute(sql, args)] == expected


def test_descending_keys_and_nested_index() -> None:
    from projection_kit import Observation, Row
    from projection_kit.contracts.models import Contract
    from projection_kit.query.sqlite import configure_indexes

    class Details(Contract):
        score: int | None

    class Result(Contract):
        details: Details
        custom: dict[str, str]

    with closing(Replica(Result)) as replica, closing(Journal(Result)) as journal:
        engine = Engine(journal)
        engine.apply(
            [
                Observation[Result](
                    key=k,
                    revision=1,
                    row=Row[Result](
                        key=k,
                        topics=frozenset({"all"}),
                        value=Result(details=Details(score=i), custom={"team": k}),
                    ),
                )
                for i, k in enumerate(("a", "b", "c"))
            ]
        )
        replica.apply(engine.sync(Scope(reader="x", policy_version="1", topics=frozenset({"all"}))))
        assert [
            r.key for r in read(replica, Catalog(fields=()), View(direction="desc", limit=2))
        ] == ["c", "b"]
        catalog = Catalog.from_model(Result, include={"details.score", "custom.team"})
        configure_indexes(replica, catalog, ("details.score",))
        view = View(filter=Predicate(field="details.score", op="gt", value=0), sort="custom.team")
        assert [r.key for r in read(replica, catalog, view)] == ["b", "c"]


def test_page_rejects_payload_under_wrong_key() -> None:
    from projection_kit.contracts.errors import ReplayError

    with Journal(Ticket) as journal, Replica(Ticket) as replica:
        engine = Engine(journal)
        engine.apply([edit("a", 1, "open"), edit("b", 1, "closed")])
        replica.apply(
            engine.sync(Scope(reader="x", policy_version="1", topics=frozenset({"payments"})))
        )
        with replica.db:
            replica.db.execute(
                "UPDATE items SET payload=(SELECT payload FROM items WHERE key='b') WHERE key='a'"
            )
        with pytest.raises(ReplayError, match="key"):
            read(replica, Catalog(fields=()), View(limit=1))


def test_explicit_custom_field_on_committed_rows() -> None:
    from pydantic import BaseModel

    from projection_kit import Observation, Row
    from projection_kit.query.sqlite import configure_indexes

    class Record(BaseModel):
        custom: dict[str, object]

    catalog = Catalog(
        fields=(
            FilterField(
                key="custom.rank", label="Rank", kind="number", operators=("gte", "is_null")
            ),
        )
    )
    catalog.validate_model(Record)
    records: dict[str, dict[str, object]] = {
        "num": {"rank": 1},
        "bool": {"rank": True},
        "str": {"rank": "1"},
        "list": {"rank": [1]},
        "null": {"rank": None},
        "missing": {},
    }
    with Journal(Record) as journal, Replica(Record) as replica:
        engine = Engine(journal)
        scope = Scope(reader="r", policy_version="1", topics=frozenset({"all"}))
        engine.apply(
            [
                Observation[Record](
                    key=key,
                    revision=1,
                    row=Row[Record](key=key, topics=scope.topics, value=Record(custom=custom)),
                )
                for key, custom in records.items()
            ]
        )
        replica.apply(engine.sync(scope))
        configure_indexes(replica, catalog, ("custom.rank",))
        match = View(filter=Predicate(field="custom.rank", op="gte", value=1))
        missing = View(filter=Predicate(field="custom.rank", op="is_null"))
        assert [row.key for row in read(replica, catalog, match)] == ["num"]
        assert [row.key for row in read(replica, catalog, missing)] == ["missing", "null"]


@pytest.mark.parametrize("aliases", [True, False])
def test_dataclass_catalog_matches_stored_keys_with_and_without_indexes(aliases: bool) -> None:
    from pydantic import BaseModel, ConfigDict, Field, Json
    from pydantic.dataclasses import dataclass

    from projection_kit import Row
    from projection_kit.contracts.models import Cursor, Frame
    from projection_kit.query.sqlite import configure_indexes

    @dataclass(config=ConfigDict(serialize_by_alias=aliases, populate_by_name=True))
    class Details:
        score: int = Field(alias="points")

    class Result(BaseModel):
        model_config = ConfigDict(serialize_by_alias=not aliases)
        details: Details
        blob: Json[dict[str, int]]

    value = Result.model_validate({"details": {"points": 3}, "blob": '{"rank":4}'})
    stored = value.model_dump(mode="json", round_trip=True)
    name = next(iter(stored["details"]))
    key = f"details.{name}"
    catalog = Catalog.from_model(Result, include={key, "blob"})
    catalog.validate_model(Result)
    with pytest.raises(ValueError):
        Catalog.from_model(
            Result, include={"details.points" if name == "score" else "details.score"}
        )
    with pytest.raises(ValueError):
        Catalog.from_model(Result, include={"blob.rank"})
    row = Row[Result](key="one", topics=frozenset({"a"}), value=value)
    with closing(Replica(Result)) as replica:
        replica.apply(Frame[Result](start=None, through=Cursor(binding="a", seq=1), upserts=(row,)))
        for indexes in ((), (key, "blob")):
            configure_indexes(replica, catalog, indexes)
            for path, operand in ((key, 3), ("blob", stored["blob"])):
                view = View(filter=Predicate(field=path, op="eq", value=operand))
                assert read(replica, catalog, view) == (row,)


def test_numeric_limits_preserve_order_and_progress() -> None:
    from pydantic import BaseModel

    from projection_kit import Observation, Row
    from projection_kit.contracts.models import Cursor, Frame
    from projection_kit.query.sqlite import configure_indexes

    class Item(BaseModel):
        # Even if an earlier field disables portable repair, validate the whole row.
        large: int = 2**53
        rank: int

    def row(key: str, rank: int) -> Row[Item]:
        return Row[Item](key=key, topics=frozenset({"t"}), value=Item(rank=rank))

    catalog = Catalog.from_model(Item, include={"rank"})
    low, high = -(2**63), 2**63 - 1
    valid = (row("a", high), row("b", high - 1), row("c", low))
    with closing(Replica(Item)) as replica, closing(Journal(Item)) as journal:
        engine = Engine(journal)
        engine.apply([Observation[Item](key=r.key, revision=1, row=r) for r in valid], 1)
        frame = engine.sync(Scope(reader="r", policy_version="1", topics=frozenset({"t"})))
        replica.apply(frame)
        for n in (high + 1, high + 2, low - 1):
            invalid = row("x", n)
            with pytest.raises(ValueError, match="numeric range"):
                engine.apply([Observation[Item](key="x", revision=2, row=invalid)], 2)
            assert engine.watermark == 1 and engine.head == frame.through.seq
            with pytest.raises(ValueError, match="numeric range"):
                replica.apply(
                    Frame[Item](
                        start=None,
                        through=Cursor(binding=frame.through.binding, seq=5),
                        upserts=(row("y", 2**53), invalid),
                    )
                )
            assert replica.cursor == frame.through
            with pytest.raises(ValueError):
                compile_view(catalog, View(filter=Predicate(field="rank", op="in", value=(1, n))))
        for indexes in ((), ("rank",)):
            configure_indexes(replica, catalog, indexes)
            assert read(replica, catalog, View(sort="rank")) == valid[::-1]


def test_compound_index_uses_equality_prefix_and_stable_direction() -> None:
    from projection_kit.configuration.plans import DatasetSettings
    from projection_kit.contracts.catalog import LocalIndex
    from projection_kit.query.sqlite import configure_indexes, explain

    class Assigned(Ticket):
        team: str

    catalog = Catalog.from_model(Assigned, include={"status", "team"})
    spec = LocalIndex(fields=("team", "status"), direction="desc")
    settings = DatasetSettings.model_validate_json(
        '{"indexes":[{"fields":["team","status"],"direction":"desc"}]}'
    )
    assert settings.indexes == (spec,)
    with pytest.raises(ValueError):
        LocalIndex.model_validate({"fields": {"team", "status"}})
    view = View(
        filter=Predicate(field="team", op="eq", value="payments"), sort="status", direction="desc"
    )
    with closing(Replica(Assigned)) as replica:
        configure_indexes(replica, catalog, (spec,))
        plan = explain(replica, catalog, view)
        assert any("SEARCH items USING INDEX pk_field_" in line for line in plan)
        assert all("TEMP B-TREE" not in line and "payments" not in line for line in plan)
        before = replica.db.execute("PRAGMA schema_version").fetchone()
        configure_indexes(replica, catalog, (spec,))
        assert replica.db.execute("PRAGMA schema_version").fetchone() == before
        with pytest.raises(ValueError):
            configure_indexes(replica, catalog, (LocalIndex(fields=("team", "missing")),))
        assert explain(replica, catalog, view) == plan
        configure_indexes(replica, catalog, ())
        assert all("pk_field_" not in line for line in explain(replica, catalog, view))
    for fields in ((), ("status", "status"), ("status' --",)):
        with pytest.raises(ValueError):
            LocalIndex(fields=fields)
    with pytest.raises(ValueError, match="duplicate"):
        DatasetSettings(indexes=("status", LocalIndex(fields=("status",))))


@pytest.mark.parametrize("direction", ["asc", "desc"])
@pytest.mark.parametrize("sort", [None, "details.rank"])
def test_following_matches_offsets_even_when_boundary_disappears(
    direction: Literal["asc", "desc"], sort: str | None
) -> None:
    from projection_kit import Row
    from projection_kit.contracts.catalog import LocalIndex
    from projection_kit.contracts.models import Cursor, Frame
    from projection_kit.query.sqlite import configure_indexes

    class Score(Ticket):
        details: dict[str, int | None]

    catalog = Catalog.from_model(Score, include={"status", "details.rank"})
    rows = tuple(
        Row[Score](
            key=f"k'{i}",
            topics=frozenset({"t"}),
            value=Score(status="skip" if i == 4 else "ok", details={"rank": v} if i else {}),
        )
        for i, v in enumerate((None, 2, 0, 2, 3, None, 2, 2**63 - 1, -(2**63)))
    )
    view = View(
        filter=Predicate(field="status", op="in", value=("ok", "also")),
        sort=sort,
        direction=direction,
        limit=2,
    )
    with closing(Replica(Score)) as local:
        local.apply(Frame[Score](start=None, through=Cursor(binding="x", seq=1), upserts=rows))
        expected = read(local, catalog, view.model_copy(update={"limit": 100}))
        assert len(expected) == 8
        for indexed in (False, True):
            if indexed:
                configure_indexes(
                    local,
                    catalog,
                    (LocalIndex(fields=("status", "details.rank"), direction=direction),),
                )
            current = view
            for start in range(0, len(expected), view.limit):
                page = read(local, catalog, current)
                assert page == expected[start : start + view.limit]
                current = View.model_validate_json(current.following(page[-1]).model_dump_json())
                sql, params = compile_view(catalog, current)
                assert page[-1].key not in sql
                assert (
                    tuple(local.decode(p) for (p,) in local.db.execute(sql, params))
                    == expected[start + 2 : start + 4]
                )
            assert not read(local, catalog, current)
        after = view.following(expected[1])
        local.apply(
            Frame[Score](
                start=1, through=Cursor(binding="x", seq=2), upserts=(), removes=(expected[1].key,)
            )
        )
        assert read(local, catalog, after) == expected[2:4]
        with pytest.raises(ValueError, match="offset"):
            View.model_validate({**after.model_dump(), "offset": 1})


def test_float_boundary_uses_sqlite_json_rounding() -> None:
    from projection_kit import Row
    from projection_kit.contracts.models import Cursor, Frame

    class Sample(Ticket):
        rank: float

    catalog = Catalog.from_model(Sample, include={"rank"})
    # SQLite 3.46 rounds this decimal differently from a bound Python float.
    rows = tuple(
        Row[Sample](key=key, topics=frozenset({"x"}), value=Sample(status="ok", rank=rank))
        for key, rank in (("a", 0.06024024502137049), ("b", 0.06024024502137049), ("c", 1.0))
    )
    with Replica(Sample) as local:
        local.apply(Frame[Sample](start=None, through=Cursor(binding="a", seq=1), upserts=rows))
        view = View(sort="rank", limit=1)
        for row in rows:
            assert read(local, catalog, view) == (row,)
            view = view.following(row)
        assert not read(local, catalog, view)
