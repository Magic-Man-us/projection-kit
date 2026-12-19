import unittest

import pytest
from pydantic import ValidationError

from projection_kit.contracts.catalog import Catalog, FilterField


@pytest.mark.unit
class CatalogTests(unittest.TestCase):
    def test_field_contract(self) -> None:
        field = FilterField(key="score", label="Score", kind="number", operators=("eq", "gt"))
        catalog = Catalog(fields=(field,))
        self.assertEqual(Catalog.model_validate_json(catalog.model_dump_json()), catalog)
        with self.assertRaises(ValidationError):
            Catalog(fields=(field, field))
        for change in (
            {"key": "name..foo"},
            {"operators": ()},
            {"operators": ("eq", "eq")},
            {"operators": ("contains",)},
            {"kind": "boolean"},
        ):
            with self.subTest(change=change), self.assertRaises(ValidationError):
                FilterField.model_validate({**field.model_dump(), **change})

    def test_catalog_rejects_a_bare_string_even_when_each_letter_is_a_field(self) -> None:
        from pydantic import BaseModel

        class Item(BaseModel):
            id: str
            i: int
            d: int

        with self.assertRaises(ValueError):
            Catalog.from_model(Item, include="id")  # type: ignore[arg-type]
        self.assertEqual(Catalog.from_model(Item, include=set()).fields, ())
        fields = Catalog.from_model(Item, include=frozenset({"id"})).fields
        self.assertEqual([field.key for field in fields], ["id"])

    def test_derived_fields_are_opt_in_and_use_serialized_names(self) -> None:
        from pydantic import BaseModel, Field, computed_field

        class Record(BaseModel):
            enabled: bool
            amount: int | float | None
            status: str = Field(alias="state")
            secret: str = Field(exclude=True)
            names: list[str]
            custom: dict[str, int]
            mixed: int | str

            @computed_field
            def transient(self) -> int:
                return 0

        result = Catalog.from_model(Record, include={"status", "amount", "enabled", "custom.score"})
        self.assertEqual(
            [(f.key, f.kind) for f in result.fields],
            [
                ("amount", "number"),
                ("custom.score", "number"),
                ("enabled", "boolean"),
                ("status", "string"),
            ],
        )
        result.validate_model(Record)
        for invalid in (
            "transient",
            "state",
            "secret",
            "names",
            "mixed",
            "custom",
            "enabled.x",
            "custom.a[0]",
            "custom.a'",
        ):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                Catalog.from_model(Record, include={invalid})
        Catalog(
            fields=(FilterField(key="mixed", kind="number", operators=("eq",), label="Mixed"),)
        ).validate_model(Record)

    def test_nested_models_use_their_own_serialization_alias_policy(self) -> None:
        from pydantic import BaseModel, ConfigDict, Field

        class Details(BaseModel):
            model_config = ConfigDict(serialize_by_alias=True)
            score: int = Field(alias="points")

        class Result(BaseModel):
            details: Details
            status: str = Field(alias="state")

        result = Result.model_validate({"details": {"points": 10}, "state": "ok"})
        stored = result.model_dump(mode="json", round_trip=True)
        field = next(iter(stored["details"]))
        catalog = Catalog.from_model(Result, include={f"details.{field}", "status"})
        catalog.validate_model(Result)
        with self.assertRaises(ValueError):
            Catalog.from_model(
                Result, include={"details.score" if field == "points" else "details.points"}
            )

    def test_identity_normalizes_nested_sets_under_the_actual_dump_key(self) -> None:
        from pydantic import BaseModel, ConfigDict, Field

        from projection_kit.contracts.identity import identity_data

        class Details(BaseModel):
            model_config = ConfigDict(serialize_by_alias=True)
            scores: set[int] = Field(serialization_alias="points")
            others: set[int] = Field(serialization_alias="")

        class Query(BaseModel):
            details: Details

        query = Query(details=Details(scores={2, 9}, others={2, 9}))
        stored = query.model_dump(mode="json", round_trip=True)["details"]
        self.assertEqual(identity_data(query)["details"], {key: [2, 9] for key in stored})

    def test_union_resolves_enum_references_before_comparing_scalar_types(self) -> None:
        from enum import StrEnum

        from pydantic import BaseModel

        class State(StrEnum):
            OPEN = "open"

        class Record(BaseModel):
            status: State | str | None
            mixed: State | int

        catalog = Catalog.from_model(Record, include={"status"})
        self.assertEqual(catalog.fields[0].kind, "string")
        catalog.validate_model(Record)
        with self.assertRaises(ValueError):
            Catalog.from_model(Record, include={"mixed"})
        Catalog(
            fields=(FilterField(key="mixed", kind="string", operators=("eq",), label="Mixed"),)
        ).validate_model(Record)

    def test_mixed_dictionary_requires_an_explicit_scalar_kind(self) -> None:
        from typing import Any

        from pydantic import BaseModel, ConfigDict, JsonValue

        class Record(BaseModel):
            model_config = ConfigDict(extra="allow")
            custom: dict[str, Any]
            typed: dict[str, JsonValue]
            scores: dict[str, int]

        def numeric(path: str) -> Catalog:
            return Catalog(
                fields=(FilterField(key=path, label="Rank", kind="number", operators=("gt",)),)
            )

        for key in ("custom.rank", "typed.rank"):
            with self.subTest(key=key):
                numeric(key).validate_model(Record)
                with self.assertRaises(ValueError):
                    Catalog.from_model(Record, include={key})
        for key in ("custmo.rank", "missing", "custom.rank.deep", "custom", "scores.rank.deep"):
            with self.subTest(key=key), self.assertRaises(ValueError):
                numeric(key).validate_model(Record)
