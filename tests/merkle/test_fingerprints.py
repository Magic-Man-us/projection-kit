"""Canonical record fingerprint test vectors."""

import json
from pathlib import Path

import pytest
from pydantic import BaseModel, Field, field_serializer

from projection_kit.merkle.fingerprint import fingerprint
from projection_kit.models import Row

pytestmark = pytest.mark.unit
VECTORS = Path(__file__).with_name("records.json")


class Ticket(BaseModel):
    title: str = Field(validation_alias="subject")
    labels: frozenset[str]
    fields: dict[str, str | None]
    internal: str = Field(default="", exclude=True)

    @field_serializer("labels")
    def ordered(self, values: frozenset[str]) -> list[str]:
        return sorted(values)


class Incident(BaseModel):
    score: float
    samples: list[int]
    active: bool


def test_shared_vectors() -> None:
    for case in json.loads(VECTORS.read_text(encoding="utf-8")):
        data = case["row"]
        if case["model"] == "ticket":
            value = dict(data["value"])
            value["subject"] = value.pop("title")
            ticket = Ticket.model_validate(dict(value, internal="excluded"))
            row = Row[Ticket](key=data["key"], topics=frozenset(data["topics"]), value=ticket)
            assert json.loads(row.model_dump_json(round_trip=True))["value"] == data["value"]
            assert fingerprint(row) == case["sha256"]
        else:
            incident = Row[Incident].model_validate_json(json.dumps(data))
            assert fingerprint(incident) == case["sha256"]


@pytest.mark.parametrize("number", [2**53, -(2**53), float("nan"), float("inf")])
def test_unsupported_numbers(number: float) -> None:
    row = Row[Incident](
        key="i", topics=frozenset(), value=Incident(score=number, samples=[], active=False)
    )
    with pytest.raises(ValueError):
        fingerprint(row)


def test_leaf_covers_key_value_and_membership() -> None:
    def digest(key: str = "T2", topic: str = "ops", score: float = 1.0) -> str:
        return fingerprint(
            Row[Incident](
                key=key,
                topics=frozenset({topic}),
                value=Incident(score=score, samples=[], active=True),
            )
        )

    assert len({digest(), digest("T1"), digest(topic="billing"), digest(score=2)}) == 4
