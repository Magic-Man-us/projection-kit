"""Check the runtime boundaries that static type checking cannot protect."""

import json
import subprocess
import sys
import unittest
from datetime import datetime
from typing import Literal, cast

import pytest
from pydantic import BaseModel, Field, ValidationError, create_model

from projection_kit import Observation, Row, Scope
from projection_kit.contracts.models import Frame
from projection_kit.publication.engine import Engine
from projection_kit.replica.sqlite import Replica
from projection_kit.storage.journal import Journal


class Build(BaseModel):
    kind: Literal["build"]
    number: int


class Release(BaseModel):
    kind: Literal["release"]
    tag: str


class Activity(BaseModel):
    event: Build | Release = Field(discriminator="kind")


@pytest.mark.unit
class ContractTests(unittest.TestCase):
    def test_core_import_is_independent_of_optional_adapters(self) -> None:
        # Other tests preload optional packages, so inspect a fresh interpreter.
        modules = set(
            json.loads(
                subprocess.check_output(
                    [
                        sys.executable,
                        "-c",
                        "import sys,json,projection_kit.contracts.wire,projection_kit.contracts.adapters,"
                        "projection_kit.destinations.delivery; print(json.dumps(list(sys.modules)))",
                    ],
                    text=True,
                )
            )
        )
        self.assertFalse(
            modules
            & {
                "fastapi",
                "sqlalchemy",
                "psycopg",
                "asyncmy",
                "opentelemetry.sdk",
                "httpx",
                "httpx_sse",
                "pydantic_settings",
                "projection_kit.recovery.checkpoint",
                "projection_kit.recovery.index",
                "projection_kit.recovery.protocol",
                "sqlite3",
                "projection_kit.storage.journal",
                "projection_kit.storage.sql",
                "projection_kit.merkle.fingerprint",
                "projection_kit.publication.batch",
                "projection_kit.replica",
                "projection_kit.configuration.environment",
                "projection_kit.emissions",
                "projection_kit.workspace",
                "projection_kit.query",
                "projection_kit.ingestion",
            }
        )

    def test_workspace_annotations_without_settings_loader(self) -> None:
        subprocess.run(
            [
                sys.executable,
                "-c",
                """
import sys
from typing import get_type_hints
from pydantic import TypeAdapter, ConfigDict
sys.modules["pydantic_settings"] = None
from projection_kit.workspace.client import ProjectionClient
hints = get_type_hints(ProjectionClient.__init__)
from projection_kit.configuration.plans import DatasetPlan, DatasetSettings
assert hints["plan"] == DatasetPlan | None
TypeAdapter(ProjectionClient.__init__, config=ConfigDict(arbitrary_types_allowed=True))
assert DatasetPlan(projections={"users": DatasetSettings()}).active["users"].enabled
assert "projection_kit.configuration.environment" not in sys.modules
""",
            ],
            check=True,
        )

    def test_missing_extras_name_the_install_and_preserve_other_errors(self) -> None:
        # Simulate missing packages even when all extras are installed for the suite.
        subprocess.run(
            [
                sys.executable,
                "-c",
                """
import importlib
import sys
from projection_kit.contracts.errors import optional_dependency

for feature, package, extra in (
    ("workspace.client", "httpx_sse", "client"),
    ("transport.api", "fastapi", "http"),
    ("configuration.environment", "pydantic_settings", "settings"),
    ("documents.repository", "sqlalchemy", "documents"),
    ("storage.sql", "sqlalchemy", "postgresql"),
):
    sys.modules[package] = None
    try:
        importlib.import_module("projection_kit." + feature)
    except ModuleNotFoundError as error:
        assert error.name == package and f"projection-kit[{extra}]" in str(error), error
        if feature == "storage.sql":
            assert "projection-kit[mysql]" in str(error)
    else:
        raise AssertionError(feature)

import asyncio
from pydantic import BaseModel
from projection_kit import Settings, Server, open_projection
class Record(BaseModel):
    name: str
async def check(kind, driver):
    settings = Settings(backend=Server(kind=kind, url=kind+"+"+driver+"://localhost/test", partition="test"))
    try:
        async with open_projection(Record, settings):
            raise AssertionError("unexpected connection")
    except ModuleNotFoundError as error:
        assert error.name == "sqlalchemy" and str(error).endswith(f"projection-kit[{kind}]"), error
for kind, driver in (("mysql", "asyncmy"), ("postgresql", "psycopg")):
    asyncio.run(check(kind, driver))

failure = ModuleNotFoundError("unrelated dependency", name="unrelated")
try:
    with optional_dependency("client", "httpx"):
        raise failure
except ModuleNotFoundError as error:
    assert error is failure
""",
            ],
            check=True,
        )

    def test_strict_payload_uses_json_validation_on_replay(self) -> None:
        class Event(BaseModel, strict=True):
            updated: datetime

        row = Row[Event].model_validate_json(
            '{"key":"a","topics":[],"value":{"updated":"2024-01-01T00:00:00"}}'
        )
        self.assertEqual(row.value.updated, datetime(2024, 1, 1))
        with self.assertRaises(ValidationError):
            Row[Event].model_validate(
                {"key": "a", "topics": frozenset(), "value": {"updated": "2024-01-01T00:00:00"}}
            )

    def test_row_honors_explicit_instance_revalidation(self) -> None:
        class Count(BaseModel, revalidate_instances="always"):
            number: int = Field(gt=0)

        class Parent(Count, revalidate_instances="subclass-instances"):
            pass

        class Child(Parent):
            pass

        with self.assertRaises(ValidationError):
            Row[Count](key="a", topics=frozenset(), value=Count.model_construct(number=0))
        with self.assertRaises(ValidationError):
            Row[Parent](key="a", topics=frozenset(), value=Child.model_construct(number=0))
        parent = Parent(number=1)
        self.assertIs(Row[Parent](key="a", topics=frozenset(), value=parent).value, parent)

    def test_invalid_cached_value_cannot_advance_checkpoint(self) -> None:
        class Count(BaseModel):
            number: int = Field(gt=0)

        with self.assertRaises(ValidationError):
            Row[Count].model_validate({"key": "a", "topics": frozenset(), "value": {"number": 0}})
        journal = Journal(Count)
        self.addCleanup(journal.close)
        engine = Engine(journal)
        stale = Count(number=1)
        stale.number = 0
        row = Row[Count](key="a", topics=frozenset(), value=stale)
        with self.assertRaises(ValidationError):
            engine.apply([Observation[Count](key="a", revision=1, row=row)], mark=10)
        self.assertEqual((journal.head, engine.watermark), (0, 0))
        self.assertEqual(list(journal.rows()), [])

    def test_discriminated_variants_survive_cold_replay(self) -> None:
        journal = Journal(Activity)
        self.addCleanup(journal.close)
        engine = Engine(journal)
        scope = Scope(reader="x", topics=frozenset({"ci"}), policy_version="1")
        cursor = engine.sync(scope).through
        events = (Build(kind="build", number=2), Release(kind="release", tag="v1"))
        for event in events:
            row = Row[Activity](key=event.kind, topics=scope.topics, value=Activity(event=event))
            engine.apply([Observation[Activity](key=event.kind, revision=1, row=row)])
        frame = Engine(journal).sync(scope, cursor)
        self.assertEqual(frame.start, 0)
        self.assertEqual(tuple(r.value.event for r in frame.upserts), events)

    def test_generated_model_and_wrong_replica(self) -> None:
        metric = create_model("Metric", count=(int, ...))
        journal = Journal(metric)
        self.addCleanup(journal.close)
        engine = Engine(journal)
        scope = Scope(reader="x", topics=frozenset({"stats"}), policy_version="1")
        page = engine.contracts.page.model_validate_json(
            '{"observations":[{"key":"a","revision":1,"row":'
            '{"key":"a","topics":["stats"],"value":{"count":4}}}]}'
        )
        engine.apply(page.observations)
        frame = engine.sync(scope)
        self.assertEqual(frame.upserts[0].value.model_dump(), {"count": 4})
        replica = Replica(Activity)
        self.addCleanup(replica.close)
        with self.assertRaises(ValidationError):
            replica.apply(cast(Frame[Activity], frame))
        self.assertIsNone(replica.cursor)
