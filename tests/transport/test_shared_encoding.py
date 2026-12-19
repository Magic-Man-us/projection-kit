"""Count actual model serializer calls after the source commit."""

import asyncio
import unittest
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, aclosing
from datetime import UTC, datetime
from typing import ClassVar, cast
from unittest.mock import patch

import pytest
from pydantic import BaseModel, field_serializer

from projection_kit import Observation, Row, Scope
from projection_kit.configuration.timing import StreamSettings
from projection_kit.contracts.wire import ErrorEnvelope, ProjectedResponse
from projection_kit.observability.context import RequestContext
from projection_kit.observability.middleware import Exchange
from projection_kit.publication.engine import Engine
from projection_kit.storage.journal import Journal
from projection_kit.synchronization.receipts import sign
from projection_kit.transport.channels import Delivery, _Channel, channel


class Item(BaseModel):
    calls: ClassVar[int] = 0
    text: str

    @field_serializer("text")
    def serialize(self, value: str) -> str:
        Item.calls += 1
        return value


class Query(BaseModel):
    pass


@pytest.mark.integration
class EncodingTests(unittest.IsolatedAsyncioTestCase):
    def test_sharing_requires_a_boolean(self) -> None:
        journal = Journal(Item)
        self.addCleanup(journal.close)

        async def deny(token: str, query: Query) -> None:
            return None

        with self.assertRaisesRegex(TypeError, "share_payloads"):
            channel("items", Engine(journal), Query, deny, share_payloads=cast(bool, "false"))

    async def test_shared_live_encoding(self) -> None:
        await self.check_encoding(True, 1)

    async def test_default_keeps_per_request_serialization(self) -> None:
        await self.check_encoding(False, 100)

    async def check_encoding(self, share: bool, expected: int) -> None:
        journal = Journal(Item)
        self.addCleanup(journal.close)
        engine = Engine(journal)
        topics = frozenset({"team"})
        revoked: set[str] = set()

        async def authorize(token: str, query: Query) -> Scope | None:
            reader = token
            if reader in revoked:
                return None
            grants = frozenset({"other"}) if reader.startswith("other") else topics
            return Scope(reader=reader, topics=grants, policy_version="1")

        source = (
            channel("items", engine, Query, authorize, share_payloads=True)
            if share
            else channel("items", engine, Query, authorize)
        )
        assert isinstance(source, _Channel)
        key = b"k" * 32
        async with AsyncExitStack() as stack, asyncio.timeout(5):

            async def connect(rid: str) -> AsyncGenerator[Delivery]:

                context = RequestContext(
                    request_id=rid,
                    trace_id=None,
                    started_at=datetime.now(UTC),
                    method="POST",
                    route="/v1/sync",
                )
                exchange = Exchange(
                    context,
                    lambda _: None,
                    0,
                    envelope_id=rid,
                    timing=rid in {"slow", "batched", 'reader-"0'},
                )
                opened = await source._open(
                    Query(),
                    None,
                    rid,
                    key,
                    StreamSettings(),
                    True,
                    False,
                    exchange,
                    None,
                )
                assert not isinstance(opened, ErrorEnvelope)
                stream = await stack.enter_async_context(aclosing(opened.events))
                initial = await (await anext(stream))()
                assert isinstance(initial, str) and "commit_started_ns" not in initial
                return stream

            readers = [f'reader-"{i}' for i in range(100)]
            streams = [await connect(rid) for rid in readers]
            slow = await connect("slow")
            batched = await connect("batched")
            expired = await connect("revoked")
            revoked.add("revoked")
            for revision in (1, 2):
                item = Item(text=f'λ "\n}},"through":{{ {revision}')
                row = Row[Item](key="x", topics=topics, value=item)
                with patch("projection_kit.publication.engine.time_ns", return_value=revision):
                    engine.apply([Observation[Item](key="x", revision=revision, row=row)])
                Item.calls = 0
                bindings = set()
                for rid, stream in zip(readers, streams, strict=True):
                    event = await (await anext(stream))()
                    assert isinstance(event, str)
                    response = ProjectedResponse[Item].model_validate_json(
                        event.split("data: ", 1)[1]
                    )
                    if rid == readers[0]:
                        self.assertEqual(response.commit_started_ns, revision)
                    else:
                        self.assertNotIn("commit_started_ns", event)
                    self.assertEqual(response.request_id, rid)
                    self.assertEqual(response.projection, "items")
                    self.assertEqual(response.data.upserts, (row,))
                    self.assertEqual(response.resume, sign(key, response.data.through))
                    bindings.add(response.data.through.binding)
                self.assertEqual(len(bindings), 100)
                self.assertEqual(Item.calls, expected)
                if revision == 1:
                    delayed = await anext(slow)
                    first = row
                    denied = await (await anext(expired))()
                    assert isinstance(denied, ErrorEnvelope)
                    self.assertEqual(denied.code, "access_changed")
            combined = await (await anext(batched))()
            assert isinstance(combined, str)
            batch = ProjectedResponse[Item].model_validate_json(combined.split("data: ", 1)[1])
            self.assertEqual((batch.commit_started_ns, batch.data.through.seq), (1, 2))
            # Head 2 now has a cached body. A queued delivery still owns head 1.
            for seq, original in enumerate((first, row), start=1):
                delivery = delayed if seq == 1 else await anext(slow)
                event = await delivery()
                assert isinstance(event, str)
                response = ProjectedResponse[Item].model_validate_json(event.split("data: ", 1)[1])
                self.assertEqual(response.data.upserts, (original,))
                self.assertEqual(response.request_id, "slow")
                self.assertEqual(response.commit_started_ns, seq)
                self.assertEqual(response.data.through.seq, seq)
                self.assertEqual(response.resume, sign(key, response.data.through))
            others = [await connect(f"other-{i}") for i in range(2)]
            # Moving a row is a removal for one grant
            # and an upsert for the other. Neither payload may cross scopes.
            moved = Row[Item](key="x", topics=frozenset({"other"}), value=Item(text="private"))
            engine.apply([Observation[Item](key="x", revision=3, row=moved)])
            Item.calls = 0
            for stream in (streams[0], others[0], streams[1], others[1]):
                event = await (await anext(stream))()
                assert isinstance(event, str)
                response = ProjectedResponse[Item].model_validate_json(event.split("data: ", 1)[1])
                if stream in others:
                    self.assertEqual(response.data.upserts, (moved,))
                    self.assertEqual(response.data.removes, ())
                else:
                    self.assertNotIn("private", event)
                    self.assertEqual(response.data.removes, ("x",))
                    self.assertEqual(response.data.upserts, ())
            self.assertEqual(Item.calls, 1 if share else 2)
