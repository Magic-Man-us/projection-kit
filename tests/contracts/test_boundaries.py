"""The same typed value must survive every publication and transport boundary."""

import asyncio
import os
import sqlite3
import threading
from datetime import datetime
from pathlib import Path
from unittest.mock import Mock, patch
from uuid import UUID

import httpx
import pytest
from fastapi import Request
from opentelemetry import trace
from pydantic import BaseModel, Field, ValidationError, ValidationInfo, field_validator
from sqlalchemy.ext.asyncio import create_async_engine

from projection_kit import Observation, Row, Scope, open_projection
from projection_kit.contracts.errors import RevisionConflict
from projection_kit.contracts.identity import same_value
from projection_kit.contracts.models import Contract
from projection_kit.documents.repository import DocumentRepository
from projection_kit.ingestion.feed import Revision
from projection_kit.observability.signals import Operation, Telemetry
from projection_kit.replica.group import ReplicaGroup, destination
from projection_kit.replica.sqlite import Replica
from projection_kit.transport.api import create_multiplex_app
from projection_kit.transport.channels import channel
from projection_kit.workspace.client import ProjectionClient

pytestmark = pytest.mark.integration


class Mixed(BaseModel):
    team: bool | int | float = Field(default=True, alias="teamId")


class Strict(Contract):
    at: datetime
    ids: frozenset[UUID]
    tags: tuple[str, ...]

    @field_validator("at")
    @classmethod
    def json_time(cls, value: datetime, info: ValidationInfo) -> datetime:
        if info.mode != "json":
            raise ValueError("JSON required")
        return value


def test_subscription_preserves_json_types_and_mode() -> None:
    async def check() -> None:
        async def identify(request: Request) -> str:
            return "reader"

        seen: list[BaseModel] = []

        async def grant(actor: str, query: BaseModel) -> Scope:
            seen.append(query)
            return Scope(reader=actor, topics=frozenset(), policy_version="1")

        strict = Strict.model_validate_json(
            '{"at":"2026-01-01T00:00:00Z","ids":["00000000-0000-0000-0000-000000000001"],"tags":["a"]}'
        )
        async with open_projection(Mixed) as owner:
            app = create_multiplex_app(
                [channel("typed", owner, Strict, grant), channel("mixed", owner, Mixed, grant)],
                identify=identify,
                signing_key=os.urandom(32),
            )
            with Replica(Mixed) as a, Replica(Mixed) as b:
                group = ReplicaGroup(
                    destination("typed", strict, a), destination("mixed", Mixed(teamId=1), b)
                )
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app), base_url="http://local"
                ) as http:
                    response = await http.post(
                        "/v1/sync",
                        content=group.request("q", live=False),
                        headers={"Content-Type": "application/json"},
                    )
                    assert response.status_code == 200
                    assert strict in seen
                    teams = [q.team for q in seen if isinstance(q, Mixed)]
                    assert teams and all(type(t) is int and t == 1 for t in teams)

    asyncio.run(check())


@pytest.mark.parametrize("number", [1, 1.0])
def test_lossy_writes_never_commit(number: int | float) -> None:
    class InputOnly(BaseModel):
        team: bool | int | float = Field(default=True, validation_alias="teamId")

    async def check() -> None:
        value = Mixed(teamId=number)
        row = Row[Mixed](key="k", topics=frozenset(), value=value)
        async with open_projection(Mixed) as owner:
            with pytest.raises(ValueError, match="round-trip"):
                await owner.commit([Observation[Mixed](key="k", row=row, revision=1)])
            assert owner.head == 0
        db = create_async_engine("sqlite+aiosqlite://")
        try:
            repo = DocumentRepository(Mixed, db, partition="test", collection="items")
            await repo.install()
            # Documents can use the alias to preserve the exact numeric type.
            await repo.upsert("k", value)
            restored = await repo.get("k")
            assert restored is not None and type(restored.team) is type(number)
            assert restored.team == number

            lossy = DocumentRepository(InputOnly, db, partition="test", collection="lossy")
            await lossy.install()
            with pytest.raises(ValueError, match="round-trip"):
                await lossy.upsert("k", InputOnly(teamId=number))
            assert await lossy.get("k") is None
        finally:
            await db.dispose()

    asyncio.run(check())


def test_position_limits() -> None:
    maximum = 2**63 - 1
    assert Observation[Mixed](key="k", revision=maximum, row=None).revision == maximum
    with pytest.raises(ValidationError):
        Observation[Mixed](key="k", revision=maximum + 1, row=None)
    with pytest.raises(ValidationError):
        Revision[Mixed](key="k", revision=maximum + 1, value=None)


def test_numeric_types_survive_nested_comparisons() -> None:
    assert same_value({"x": [{2, 1}]}, {"x": [{1, 2}]})
    assert not same_value({"x": [{True}]}, {"x": [{1}]})
    assert not same_value({1: ("a",)}, {1.0: ("a",)})
    assert not same_value({"x": (False,)}, {"x": (0,)})


def test_worker_owns_sqlite_files(tmp_path: Path) -> None:
    threads: list[int] = []
    connect = sqlite3.connect

    def observe(path: str, **kwargs: object) -> sqlite3.Connection:
        threads.append(threading.get_ident())
        return connect(path, timeout=0)

    async def check() -> None:
        client = ProjectionClient(
            "https://example.org/sync",
            directory=tmp_path,
            identity="user",
            http_factory=lambda: httpx.AsyncClient(
                transport=httpx.MockTransport(lambda _: httpx.Response(403))
            ),
        )
        client.subscribe("mixed", Mixed, Mixed())
        with patch("sqlite3.connect", side_effect=observe):
            async with client:
                assert len(threads) == 2 and len(set(threads)) == 1
                assert threading.get_ident() not in threads

    asyncio.run(check())


def test_tracing_does_not_replace_application_errors() -> None:
    provider = Mock(spec=trace.TracerProvider)
    span = Mock(spec=trace.Span)
    span.set_status.side_effect = RuntimeError("span failed")
    provider.get_tracer.return_value.start_span.return_value = span
    signals = Telemetry(tracer_provider=provider)
    error = RevisionConflict("original")
    with pytest.raises(RevisionConflict) as exc, signals._operation(Operation.COMMIT):
        raise error
    assert exc.value is error
    span.end.assert_called_once()


def test_bad_span_preserves_http_response() -> None:
    from tests.support.host import identify
    from tests.support.workspace import Selection, grant

    async def check() -> None:
        provider = Mock(spec=trace.TracerProvider)
        span = Mock(spec=trace.Span)
        provider.get_tracer.return_value.start_span.return_value = span
        span.get_span_context.side_effect = RuntimeError("context failed")
        span.set_attribute.side_effect = RuntimeError("attribute failed")
        span.end.side_effect = RuntimeError("end failed")
        async with open_projection(Mixed) as owner:
            app = create_multiplex_app(
                [channel("items", owner, Selection, grant)],
                identify=identify,
                signing_key=os.urandom(32),
                signals=Telemetry(tracer_provider=provider),
            )
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://local"
            ) as http:
                response = await http.get("/missing")
                assert response.status_code == 404 and response.headers["X-Request-ID"]
                span.get_span_context.assert_called()
                span.set_attribute.assert_called()
                span.end.assert_called_once()

    asyncio.run(check())
