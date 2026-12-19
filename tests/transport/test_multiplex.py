import asyncio
import json
import os
import unittest
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import aclosing
from unittest.mock import patch

import httpx
import pytest
from pydantic import BaseModel, Field, ValidationError
from starlette.requests import ClientDisconnect
from starlette.types import Message

from examples.multiple_sources import Product
from examples.tickets import Ticket, edit
from projection_kit import Observation, Row, Scope
from projection_kit.configuration.timing import StreamSettings
from projection_kit.contracts.errors import ReplayError, WriterUnavailable
from projection_kit.contracts.models import Contract, Cursor, Frame
from projection_kit.contracts.wire import ProjectedError, ProjectedResponse
from projection_kit.observability.context import AuditEvent
from projection_kit.publication.engine import Engine
from projection_kit.replica.group import ReplicaGroup, destination
from projection_kit.replica.sqlite import Replica
from projection_kit.storage.journal import Journal
from projection_kit.transport.api import create_multiplex_app
from projection_kit.transport.channels import channel
from projection_kit.transport.multiplex import merge
from tests.support.host import identify
from tests.support.loopback import receive_once, serve
from tests.support.merkle_reference import tree_from_rows


class Team(Contract):
    team: str


class Catalog(Contract):
    region: str


@pytest.mark.integration
class SyncTests(unittest.IsolatedAsyncioTestCase):
    async def test_independent_channel_cancellation_is_visible(self) -> None:
        from projection_kit import ProjectionError

        async def source(cancel: bool) -> AsyncGenerator[int]:
            yield 1
            if cancel:
                raise asyncio.CancelledError
            yield 2

        async with asyncio.timeout(2):
            events = [item async for item in merge({"a": source(True), "b": source(False)})]
        self.assertEqual([e.item for e in events if e.name == "b"], [1, 2])
        channel_events = [e.item for e in events if e.name == "a"]
        self.assertEqual(channel_events[0], 1)
        self.assertIsInstance(channel_events[1], ProjectionError)

    async def test_query_alias_reaches_authorization(self) -> None:
        class Query(BaseModel):
            team: str = Field(default="all", alias="teamId")

        seen: list[str] = []

        async def authorize(principal: str, query: Query) -> Scope:
            seen.append(query.team)
            return self.scope

        app = create_multiplex_app(
            [channel("tickets", self.tickets, Query, authorize)],
            identify=identify,
            signing_key=os.urandom(32),
        )
        with Replica(Ticket) as replica:
            group = ReplicaGroup(destination("tickets", Query(teamId="red"), replica))
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://local"
            ) as http:
                response = await http.post(
                    "/v1/sync",
                    content=group.request("r", live=False),
                    headers={"Authorization": "Bearer valid", "Content-Type": "application/json"},
                )
                assert response.status_code == 200
                assert seen and set(seen) == {"red"}

    async def asyncSetUp(self) -> None:
        tickets = Journal(Ticket)
        products = Journal(Product)
        self.addCleanup(tickets.close)
        self.addCleanup(products.close)
        self.tickets = Engine(tickets, capacity=1, chunk_size=1)
        self.products = Engine(products)
        self.tickets.apply([edit(str(i), 1, "open") for i in range(4)])
        self.products.apply(
            [
                Observation[Product](
                    key="p",
                    revision=1,
                    row=Row[Product](
                        key="p", topics=frozenset({"payments"}), value=Product(name="Billing")
                    ),
                )
            ]
        )
        self.scope = Scope(
            reader="alice", tenant_id="org", policy_version="1", topics=frozenset({"payments"})
        )
        self.refresh = 0
        self.cancel_at = 2
        self.events: list[AuditEvent] = []
        self.app = create_multiplex_app(
            [
                channel("tickets", self.tickets, Team, self.team),
                channel("products", self.products, Catalog, self.catalog),
            ],
            identify=identify,
            signing_key=os.urandom(32),
            timing=StreamSettings(
                heartbeat=7, send_timeout=0.1, retry_initial=0.03, retry_max=0.04
            ),
            audit_sink=self.events.append,
        )
        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=self.app),
            base_url="http://local",
            headers={"Authorization": "Bearer valid"},
        )
        self.addAsyncCleanup(self.client.aclose)
        self.a = {"projection": "tickets", "data": {"team": "payments"}}
        self.b = {"projection": "products", "data": {"region": "us"}}

    async def team(self, token: str, query: Team) -> Scope | None:
        return self.scope if query.team == "payments" else None

    async def catalog(self, token: str, query: Catalog) -> Scope | None:
        self.refresh += 1
        match query.region:
            case "other":
                return self.scope.model_copy(update={"tenant_id": "different"})
            case "revoked" if self.refresh > 1:
                return None
            case "cancelled" if self.refresh == self.cancel_at:
                future: asyncio.Future[Scope] = asyncio.get_running_loop().create_future()
                future.cancel()
                return await future
            case "down" if self.refresh > 1:
                raise WriterUnavailable("private database")
        return self.scope

    async def post(self, *items: object) -> httpx.Response:
        return await self.client.post(
            "/v1/sync", json={"request_id": "r", "live": False, "subscriptions": items}
        )

    async def test_interleaving_and_independent_signed_replay(self) -> None:
        response = await self.post(self.a, self.b)
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(self.events[-1].frames, 5)
        self.assertEqual(self.events[-1].context.actor_id, "alice")
        tickets = Replica(Ticket)
        products = Replica(Product)
        self.addCleanup(tickets.close)
        self.addCleanup(products.close)
        lines = [s[6:] for s in response.text.splitlines() if s.startswith("data: ")]
        # The small source gets through before the large snapshot completes.
        product = ProjectedResponse[Product].model_validate_json(lines.pop(1))
        self.assertEqual(product.projection, "products")
        products.apply(product.data, resume=product.resume)
        for i, line in enumerate(lines):
            ticket = ProjectedResponse[Ticket].model_validate_json(line)
            self.assertEqual(ticket.projection, "tickets")
            self.assertEqual(ticket.resume is None, i < 3)
            tickets.apply(ticket.data, resume=ticket.resume)
        assert tickets.resume and products.resume
        self.tickets.apply([edit("0", 2, "resolved"), edit("1", 2, "closed")])
        res = await self.post(
            {**self.a, "resume": tickets.resume.model_dump()},
            {**self.b, "resume": products.resume.model_dump()},
        )
        self.assertEqual(res.status_code, 200)
        updates = [line[6:] for line in res.text.splitlines() if line.startswith("data: ")]
        self.assertEqual(len(updates), 2)
        delta = ProjectedResponse[Ticket].model_validate_json(updates[0])
        self.assertEqual((delta.data.start, delta.data.through.seq), (4, 6))
        tickets.apply(delta.data, resume=delta.resume)
        unchanged = ProjectedResponse[Product].model_validate_json(updates[1])
        self.assertEqual((unchanged.data.start, unchanged.data.through.seq), (1, 1))
        self.assertFalse(unchanged.data.upserts)
        self.assertEqual(tickets.get("0"), edit("0", 2, "resolved").row)
        bad = await self.post(self.a, {**self.b, "resume": tickets.resume.model_dump()})
        self.assertEqual(bad.status_code, 409)
        self.assertEqual(bad.json()["projection"], "products")
        self.assertEqual(self.events[-1].outcome, "invalid_cursor")
        self.assertNotIn("resolved", bad.text)

    async def test_channel_validation_and_authorization_before_headers(self) -> None:
        for batch in [
            (),
            (self.a, self.a),
            ({**self.b, "projection": "invalid"},),
            ({**self.a, "data": self.b["data"]},),
        ]:
            self.assertEqual((await self.post(*batch)).status_code, 422)
        for batch in [
            (self.b, {**self.a, "data": {"team": "denied"}}),
            (self.a, {**self.b, "data": {"region": "other"}}),
        ]:
            result = await self.post(*batch)
            self.assertEqual(result.status_code, 401)
            self.assertNotIn("Billing", result.text)
        spec = self.app.openapi()
        responses = spec["paths"]["/v1/sync"]["post"]["responses"]
        for code in ("401", "409"):
            self.assertIn("ProjectedError", json.dumps(responses[code]))
        ref = spec["paths"]["/v1/sync"]["post"]["requestBody"]["content"]["application/json"][
            "schema"
        ]["anyOf"][0]["$ref"]
        schema = spec["components"]["schemas"][ref.split("/")[-1]]
        tags = schema["properties"]["subscriptions"]["items"]["discriminator"]["mapping"]
        self.assertEqual(set(tags), {"tickets", "products"})

    async def test_catalogs_are_opt_in_and_scoped_to_requested_channels(self) -> None:
        response = await self.client.post(
            "/v1/sync",
            json=dict(request_id="r", subscriptions=[self.a], live=False, include_catalog=True),
        )
        self.assertEqual(response.status_code, 200)
        event, data = response.text.split("\n\n", 1)[0].splitlines()
        self.assertEqual(event, "event: catalog")
        self.assertEqual(json.loads(data.removeprefix("data: ")), {"tickets": {"fields": []}})

    async def test_cancelled_initial_grant_returns_an_error_envelope(self) -> None:
        self.cancel_at = 1
        response = await self.post(self.a, {**self.b, "data": {"region": "cancelled"}})
        self.assertEqual(response.status_code, 500)
        self.assertEqual(response.headers["cache-control"], "no-store")
        self.assertEqual(response.json()["code"], "internal_error")
        self.assertEqual(self.events[-1].frames, 0)

    async def test_revocation_and_stream_failure_retire_only_one_source(self) -> None:
        for region, code in (
            ("revoked", "access_changed"),
            ("down", "unavailable"),
            ("cancelled", "internal_error"),
        ):
            self.refresh = 0
            response = await self.post(self.a, {**self.b, "data": {"region": region}})
            self.assertNotIn("private database", response.text)
            self.assertNotIn("Billing", response.text)
            self.assertEqual(response.text.count("event: projection"), 4)
            self.assertEqual(response.text.count("event: error"), 1)
            failure = ProjectedError.model_validate_json(
                response.text.split("event: error\ndata: ")[1].splitlines()[0]
            )
            self.assertEqual((failure.projection, failure.code), ("products", code))
            self.assertEqual(self.events[-1].outcome, code)
            self.assertEqual(self.events[-1].frames, 4)

    async def test_registrations_hide_transport_and_storage_callbacks(self) -> None:
        source = channel("tickets", self.tickets, Team, self.team)
        with Replica(Ticket) as replica:
            binding = destination("tickets", Team(team="payments"), replica)
            for registration in (source, binding):
                assert registration.name == "tickets"
                assert {key for key in dir(registration) if not key.startswith("_")} == {"name"}

    async def test_terminal_error_after_retry_owns_audit_outcome(self) -> None:
        attempts = 0

        async def watch(
            scope: Scope, position: Cursor | None, heartbeat: float
        ) -> AsyncGenerator[Frame[Ticket]]:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                yield self.tickets.sync(scope)
                raise WriterUnavailable("retry")
            raise RuntimeError("terminal")

        with patch.object(self.tickets, "watch", watch):
            async with asyncio.timeout(3):
                response = await self.client.post(
                    "/v1/sync",
                    json=dict(request_id="r", subscriptions=[self.a], retry_channels=True),
                )
        assert attempts == 2
        assert response.text.count("event: error") == 2
        assert self.events[-1].outcome == "internal_error"

    async def test_interrupted_rebuild_retries_snapshot_until_final_chunk(self) -> None:
        initial = await self.client.post(
            "/v1/sync",
            headers={"X-Projection-Repair": "v1"},
            json=dict(request_id="r", subscriptions=[self.a], live=False),
        )
        resume = json.loads(initial.text.splitlines()[-2][6:])["resume"]
        starts: list[int | None] = []

        async def watch(
            scope: Scope, position: Cursor | None, heartbeat: float
        ) -> AsyncGenerator[Frame[Ticket]]:
            starts.append(position.seq if position else None)
            async with aclosing(self.tickets.catchup(scope, position)) as frames:
                async for frame in frames:
                    yield frame
                    if len(starts) == 1:
                        raise WriterUnavailable("interrupted rebuild")
            if len(starts) == 2:
                raise WriterUnavailable("after completion")

        with patch.object(self.tickets, "watch", watch):
            async with asyncio.timeout(3):
                response = await self.client.post(
                    "/v1/sync",
                    headers={
                        "X-Projection-Repair": "v1",
                        "X-Projection-Snapshot": b"tickets".hex(),
                    },
                    json=dict(
                        request_id="r",
                        subscriptions=[{**self.a, "resume": resume}],
                        retry_channels=True,
                    ),
                )
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(starts, [None, None, 4])
        self.assertEqual(response.text.count("event: projection"), 6)
        self.assertEqual(response.text.count("event: error"), 2)

    async def test_unmatched_answer_audits_invalid_request(self) -> None:
        response = await self.client.post(
            "/v1/sync",
            json=dict(
                kind="repair-v1",
                request_id="r",
                projection="tickets",
                nonce="0" * 32,
                prefixes=[],
                leaves={},
                decline=True,
            ),
        )
        assert response.status_code == 409 and response.json()["code"] == "invalid_request"
        assert self.events[-1].outcome == "invalid"

    async def test_retry_resumes_after_delivery_and_keeps_backoff_local(self) -> None:
        starts: list[int | None] = []

        async def watch(
            scope: Scope, position: Cursor | None, heartbeat: float
        ) -> AsyncGenerator[Frame[Ticket]]:
            self.assertEqual(heartbeat, 7)
            starts.append(position.seq if position else None)
            if len(starts) == 1:
                yield self.tickets.sync(scope)
                self.tickets.apply([edit("1", 2, "closed")])
            if len(starts) <= 2:
                raise WriterUnavailable("private detail")
            yield self.tickets.sync(scope, position)

        delays: list[float] = []

        async def sleep(delay: float) -> None:
            if delay:
                delays.append(delay)

        with patch.object(self.tickets, "watch", watch), patch.object(asyncio, "sleep", sleep):
            async with asyncio.timeout(3):
                response = await self.client.post(
                    "/v1/sync",
                    json=dict(request_id="r", subscriptions=[self.a], retry_channels=True),
                )
        self.assertEqual(delays, [0.03, 0.04])
        self.assertEqual(starts, [None, 4, 4])
        self.assertNotIn("private detail", response.text)
        self.assertEqual(response.text.count("event: error"), 2)
        self.assertEqual(response.text.count("event: projection"), 2)
        final = ProjectedResponse[Ticket].model_validate_json(response.text.splitlines()[-2][6:])
        self.assertEqual((final.data.start, final.data.through.seq), (4, 5))
        self.assertEqual(final.data.upserts[0].key, "1")

        assert self.events[-1].event == "request.finished"
        assert self.events[-1].outcome == "complete"

    async def test_failed_refresh_replays_the_unsent_delta(self) -> None:
        starts: list[int | None] = []
        checks = 0

        async def grant(token: str, query: Team) -> Scope:
            nonlocal checks
            checks += 1
            if checks == 3:  # Open and snapshot succeeded. Refresh for the delta fails.
                raise WriterUnavailable("transient authorization outage")
            return self.scope

        async def watch(
            scope: Scope, position: Cursor | None, heartbeat: float
        ) -> AsyncGenerator[Frame[Ticket]]:
            starts.append(position.seq if position else None)
            if len(starts) == 1:
                initial = self.tickets.sync(scope)
                yield initial
                self.tickets.apply([edit("1", 2, "closed")])
                position = initial.through
            yield self.tickets.sync(scope, position)

        app = create_multiplex_app(
            [channel("tickets", self.tickets, Team, grant)],
            identify=identify,
            signing_key=os.urandom(32),
        )
        async with (
            asyncio.timeout(3),
            httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://local") as http,
        ):
            with patch.object(self.tickets, "watch", watch):
                response = await http.post(
                    "/v1/sync",
                    headers={"Authorization": "Bearer valid"},
                    json=dict(request_id="r", subscriptions=[self.a], retry_channels=True),
                )
        self.assertEqual(starts, [None, 4])
        self.assertEqual(response.text.count("event: error"), 1)
        self.assertEqual(response.text.count("event: projection"), 2)
        final = ProjectedResponse[Ticket].model_validate_json(response.text.splitlines()[-2][6:])
        self.assertEqual((final.data.start, final.data.through.seq), (4, 5))

    async def test_invalid_frame_cannot_blame_an_unrelated_subscription(self) -> None:
        with Replica(Ticket) as replica:
            group = ReplicaGroup(destination("tickets", Team(team="payments"), replica))
            group.request("current")
            wire: dict[str, object] = {
                "request_id": "current",
                "projection": "tickets",
                "data": {"start": None, "through": {"binding": "b", "seq": 1}, "upserts": []},
                "resume": {"cursor": {"binding": "b", "seq": 1}, "signature": "a" * 64},
            }
            for change in ({"projection": "unknown"}, {"request_id": "old"}):
                with self.assertRaises(ReplayError):
                    group._rejected_projection(json.dumps(wire | change))
            with self.assertRaises(ValidationError):
                group._rejected_projection(json.dumps(wire | {"data": {}}))
            self.assertIsNone(replica.cursor)

    async def test_stale_delta_cannot_advertise_an_older_commit(self) -> None:
        from projection_kit.contracts.models import Resume

        replica = Replica(Ticket)
        self.addCleanup(replica.close)
        group = ReplicaGroup(destination("tickets", Team(team="payments"), replica))
        group.request("r")

        def deliver(frame: Frame[Ticket]) -> None:
            message = ProjectedResponse[Ticket](
                projection="tickets",
                request_id="r",
                data=frame,
                resume=Resume(cursor=frame.through, signature="a" * 64),
            )
            group.apply("projection", message.model_dump_json())

        deliver(self.tickets.sync(self.scope))
        self.tickets.apply([edit("1", 2, "updated")])
        older = self.tickets.sync(self.scope, replica.cursor)
        deliver(older)
        self.tickets.apply([edit("1", 3, "done")])
        newest = self.tickets.sync(self.scope, replica.cursor)
        deliver(newest)
        deliver(older)
        assert replica.cursor == newest.through
        assert group.last_commit is None
        writes = replica.db.total_changes
        deliver(self.tickets.sync(self.scope, replica.cursor))
        self.assertEqual(group.last_commit, ("tickets", newest.through))
        assert replica.db.total_changes == writes

    async def test_retry_retires_only_interrupted_staging(self) -> None:
        tickets = Replica(Ticket)
        self.addCleanup(tickets.close)
        group = ReplicaGroup(destination("tickets", Team(team="payments"), tickets))
        group.request("r", retry_channels=True)
        result = await self.post(self.a)
        frames = [s[6:] for s in result.text.splitlines() if s.startswith("data: ")]
        group.apply("projection", frames[0])
        error = ProjectedError(
            request_id="r", projection="tickets", code="unavailable", retryable=True
        )
        group.apply("error", error.model_dump_json())
        with self.assertRaises(ReplayError):
            group.apply("projection", frames[1])
        for frame in frames:
            group.apply("projection", frame)
        self.assertIsNotNone(tickets.resume)

    async def test_client_reconnect_after_partial_chunk_and_revocation(self) -> None:
        tickets = Replica(Ticket)
        products = Replica(Product)
        self.addCleanup(tickets.close)
        self.addCleanup(products.close)
        group = ReplicaGroup(
            destination("tickets", Team(team="payments"), tickets),
            destination("products", Catalog(region="us"), products),
        )

        self.assertNotIn("retry_channels", json.loads(group.request("initial")))

        async def fetch(rid: str) -> list[str]:
            response = await self.client.post(
                "/v1/sync",
                content=group.request(rid, live=False),
                headers={"Content-Type": "application/json"},
            )
            self.assertEqual(response.status_code, 200, response.text)
            return [s[6:] for s in response.text.splitlines() if s.startswith("data: ")]

        frames = await fetch("initial")
        for line in frames[:2]:
            group.apply("projection", line)
        self.assertIsNone(tickets.resume)
        self.assertIsNone(tickets.get("0"))
        self.assertIsNotNone(products.resume)
        replay = await fetch("again")
        with self.assertRaises(ReplayError):
            group.apply("projection", frames[2])
        for line in replay:
            group.apply("projection", line)
        self.assertEqual(tickets.get("0"), edit("0", 1, "open").row)
        assert tickets.resume
        self.assertEqual(tickets.resume.cursor.seq, 4)
        self.assertEqual(json.loads(replay[1])["data"]["start"], 1)
        self.assertIsNotNone(products.get("p"))
        error = ProjectedError(request_id="again", projection="products", code="access_changed")
        self.assertEqual(group.apply("error", error.model_dump_json()), error)
        self.assertIsNone(products.get("p"))
        self.assertIsNone(products.resume)
        self.assertIsNotNone(tickets.resume)
        with self.assertRaises(ReplayError):
            group.apply("projection", replay[1])

    async def test_retirement_reports_cleanup_failure_only_once(self) -> None:
        async def check(error: type[BaseException] | None) -> None:
            closed = asyncio.Event()

            async def retiring() -> AsyncGenerator[int]:
                try:
                    yield 1
                finally:
                    closed.set()
                    if error is not None:
                        raise error()

            async def healthy() -> AsyncGenerator[int]:
                await closed.wait()
                yield 2

            async with (
                asyncio.timeout(2),
                aclosing(merge({"retired": retiring(), "healthy": healthy()})) as events,
            ):
                first = await anext(events)
                self.assertEqual(first.item, 1)
                with (
                    patch.dict("projection_kit.observability.logs._recent", clear=True),
                    self.assertLogs("projection_kit.transport.multiplex", level="ERROR") as logs,
                ):
                    if error is None:
                        # Cancel the producer while the consumer holds the delivery.
                        task = next(
                            t for t in asyncio.all_tasks() if t.get_name() == "projection:retired"
                        )
                        task.cancel()
                        await asyncio.wait({task})
                    first.retire()
                    remaining = [(e.name, e.item) async for e in events]
                self.assertEqual(remaining, [("healthy", 2)])
                self.assertEqual(len(logs.records), 1)

        await check(RuntimeError)
        await check(asyncio.CancelledError)
        await check(None)

    async def test_idle_stream_releases_delivered_frames(self) -> None:
        """A subscribed reader must not pin the final page or the previous live edit."""
        import gc
        import weakref

        from projection_kit.publication.live import Reader
        from projection_kit.recovery.delivery import DeliveryPlan
        from projection_kit.recovery.delivery import Message as DeliveryMessage

        idle = asyncio.Event()
        reader = Reader()
        wait = reader.ready.wait
        frames = []
        acknowledge = DeliveryPlan.acknowledge

        async def waiting() -> bool:
            idle.set()
            return await wait()

        def observe(plan: DeliveryPlan[Ticket], message: DeliveryMessage[Ticket]) -> bool:
            frames.append(weakref.ref(message))
            return acknowledge(plan, message)

        with (
            patch("projection_kit.publication.live.Reader", return_value=reader),
            patch.object(reader.ready, "wait", waiting),
            patch.object(DeliveryPlan, "acknowledge", observe),
        ):
            async with (
                asyncio.timeout(5),
                serve(self.app) as origin,
                httpx.AsyncClient(trust_env=False) as http,
                http.stream(
                    "POST",
                    origin + "/v1/sync",
                    json={"request_id": "r", "subscriptions": [self.a]},
                    headers={"Authorization": "Bearer valid", "X-Projection-Repair": "v1"},
                ) as response,
            ):
                response.raise_for_status()
                for n in (4, 5):
                    await idle.wait()
                    idle.clear()
                    gc.collect()
                    assert len(frames) == n
                    assert all(frame() is None for frame in frames)
                    if n == 4:
                        self.tickets.apply([edit("0", 2, "closed")])

    async def test_live_disconnect_releases_both_readers(self) -> None:
        await self._disconnect(blocked=False)

    async def test_blocked_send_releases_both_readers(self) -> None:
        await self._disconnect(blocked=True)

    async def _disconnect(self, *, blocked: bool) -> None:
        request = httpx.Request(
            "POST",
            "http://local/v1/sync",
            json={"request_id": "r", "subscriptions": [self.a, self.b]},
        )

        seen: list[bytes] = []

        async def send(message: Message) -> None:
            if message["type"] == "http.response.body":
                seen.append(message["body"])
                if len(seen) == 2:
                    if blocked:
                        await asyncio.Event().wait()
                    raise OSError("closed")

        try:
            async with asyncio.timeout(2):
                await self.app(
                    {
                        "type": "http",
                        "asgi": {"spec_version": "2.4"},
                        "method": "POST",
                        "path": "/v1/sync",
                        "query_string": b"",
                        "headers": [
                            (b"content-type", b"application/json"),
                            (b"authorization", b"Bearer valid"),
                        ],
                    },
                    receive_once(request.content),
                    send,
                )
        except* (ClientDisconnect, OSError):
            pass
        else:
            self.fail("expected socket failure")
        self.assertEqual(self.events[-1].outcome, "disconnected")
        self.assertEqual(self.events[-1].frames, 1)
        self.assertFalse(self.tickets._index)
        self.assertFalse(self.products._index)

    async def test_slow_reader_and_backpressure(self) -> None:
        produced = []
        gate = asyncio.Event()

        async def source(slow: bool) -> AsyncGenerator[int]:
            if slow:
                await gate.wait()
            for i in range(10):
                produced.append(i)
                yield i

        async with (
            asyncio.timeout(1),
            aclosing(merge({"slow": source(True), "fast": source(False)})) as frames,
        ):
            ready = await anext(frames)
            self.assertEqual(ready.name, "fast")
            await asyncio.sleep(0)
            self.assertEqual(produced, [0])
            ready.retire()
            gate.set()
            self.assertEqual((await anext(frames)).name, "slow")

    async def test_live_socket_interleaves_then_resumes_from_both_replicas(self) -> None:
        queue = Replica(Ticket)
        products = Replica(Product)
        self.addCleanup(queue.close)
        self.addCleanup(products.close)
        group = ReplicaGroup(
            destination("tickets", Team(team="payments"), queue),
            destination("products", Catalog(region="us"), products),
        )

        async def receive(lines: AsyncIterator[str]) -> None:
            # This adapter emits exactly one data line per projection event.
            self.assertEqual(await anext(lines), "event: projection")
            data = await anext(lines)
            self.assertTrue(data.startswith("data: "))
            self.assertIsNone(group.apply("projection", data[6:]))
            self.assertEqual(await anext(lines), "")

        async with serve(self.app) as base_url:
            url = base_url + "/v1/sync"
            async with (
                asyncio.timeout(8),
                httpx.AsyncClient(
                    trust_env=False,
                    headers={
                        "Authorization": "Bearer valid",
                        "Content-Type": "application/json",
                    },
                ) as client,
            ):
                async with client.stream("POST", url, content=group.request("first")) as response:
                    response.raise_for_status()
                    lines = response.aiter_lines()
                    for _ in range(5):
                        await receive(lines)
                    self.tickets.apply([edit("1", 2, "closed")])
                    self.products.apply([Observation[Product](key="p", revision=2, row=None)])
                    await receive(lines)
                    await receive(lines)
                    self.assertEqual(queue.get("1"), edit("1", 2, "closed").row)
                    self.assertIsNone(products.get("p"))
                self.tickets.apply([edit("2", 2, "closed")])
                async with client.stream(
                    "POST", url, content=group.request("second", live=False)
                ) as response:
                    response.raise_for_status()
                    lines = response.aiter_lines()
                    await receive(lines)
                    await receive(lines)
                    self.assertIsNone(await anext(lines, None))
                self.assertEqual(queue.get("2"), edit("2", 2, "closed").row)
                assert queue.resume and products.resume
                self.assertEqual((queue.resume.cursor.seq, products.resume.cursor.seq), (6, 2))

    async def test_snapshot_start_retires_outstanding_repair(self) -> None:
        from projection_kit.contracts.models import Resume
        from projection_kit.recovery.protocol import Offer, Patch

        replica = Replica(Ticket)
        self.addCleanup(replica.close)
        snapshot = self.tickets.sync(self.scope)
        receipt = Resume(cursor=snapshot.through, signature="a" * 64)
        replica.apply(snapshot, resume=receipt)
        group = ReplicaGroup(destination("tickets", Team(team="payments"), replica))
        group.request("r")
        tree = tree_from_rows(snapshot.upserts)
        offer = Offer(
            request_id="r",
            projection="tickets",
            nonce="b" * 32,
            base=receipt.cursor,
            through=receipt.cursor,
            root=tree.root,
            branches=tree.branches,
        )
        patch = Patch[Ticket](
            request_id="r",
            projection="tickets",
            nonce=offer.nonce,
            resume=receipt,
            upserts=(),
            removes=(),
        )
        group._answer(offer.model_dump_json())
        stale = patch.model_copy(update={"nonce": "c" * 32})
        with self.assertRaisesRegex(ReplayError, "unsolicited"):
            group._patch(stale.model_dump_json())
        with self.assertRaisesRegex(ReplayError, "duplicate"):
            group._answer(offer.model_dump_json())

        async with aclosing(self.tickets.catchup(self.scope)) as frames:
            first = await anext(frames)
        assert first.chunk and not first.chunk.final
        message = ProjectedResponse[Ticket](
            projection="tickets", request_id="r", data=first, resume=None
        )
        group.apply("projection", message.model_dump_json())
        with self.assertRaisesRegex(ReplayError, "unsolicited"):
            group._patch(patch.model_dump_json())
        self.assertIsNone(group.last_commit)
        self.assertEqual(replica.resume, receipt)
