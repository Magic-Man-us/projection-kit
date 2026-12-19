"""Exercise real ASGI sends, structured audit events and in-process OTel providers."""

import asyncio
import json
import logging
import os
import unittest
from collections.abc import AsyncGenerator, Callable
from concurrent.futures import Executor
from contextlib import aclosing, closing
from contextvars import Context
from functools import partial
from io import StringIO
from tempfile import TemporaryDirectory
from typing import Any
from unittest.mock import Mock, patch
from uuid import uuid4

import httpx
import pytest
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import Histogram, InMemoryMetricReader, Sum
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.sdk.trace.sampling import ALWAYS_ON
from pydantic import BaseModel, Field, SecretStr
from starlette.requests import ClientDisconnect
from starlette.types import ASGIApp, Message, Send

from examples.tickets import Fixture, Ticket, edit
from projection_kit import Page, Projection, Scope, Server, Settings, SQLite, open_projection
from projection_kit.contracts.errors import RevisionConflict, WriterUnavailable
from projection_kit.contracts.models import Resume
from projection_kit.contracts.wire import ErrorEnvelope, ResponseEnvelope
from projection_kit.ingestion.polling import Poller
from projection_kit.ingestion.registry import ProjectionRegistry
from projection_kit.observability.context import AuditEvent, current_request, log_audit
from projection_kit.observability.logs import (
    ContextFilter,
    JsonFormatter,
    configure_logging,
    failure,
)
from projection_kit.observability.signals import Telemetry, telemetry
from projection_kit.publication.engine import Engine
from projection_kit.recovery.bootstrap import build_index
from projection_kit.replica.sqlite import Replica
from projection_kit.storage.journal import Journal
from projection_kit.storage.server import database, install
from projection_kit.storage.sql import writer
from projection_kit.transport.api import create_app
from projection_kit.transport.multiplex import merge
from tests.support.host import identify
from tests.support.loopback import receive_once


class Filter(BaseModel):
    limit: int = Field(json_schema_extra={"audit": True})
    note: str
    token: str = Field(json_schema_extra={"audit": True})
    data: SecretStr = Field(json_schema_extra={"audit": True})


@pytest.mark.integration
class Monitoring(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.enterContext(patch.dict("projection_kit.observability.logs._recent", clear=True))
        self.reader = InMemoryMetricReader()
        meters = MeterProvider(metric_readers=[self.reader])
        self.addCleanup(meters.shutdown)
        traces = TracerProvider(sampler=ALWAYS_ON)
        self.addCleanup(traces.shutdown)
        self.spans = InMemorySpanExporter()
        traces.add_span_processor(SimpleSpanProcessor(self.spans))
        self.signals = Telemetry(meter_provider=meters, tracer_provider=traces)
        self.events: list[AuditEvent] = []
        journal = Journal(Ticket, retention=2)
        self.addCleanup(journal.close)
        self.engine = Engine(journal, capacity=1)
        self.app = create_app(
            self.engine,
            Filter,
            self.authorize,
            identify=identify,
            signing_key=os.urandom(32),
            audit_sink=self.events.append,
            signals=self.signals,
        )
        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=self.app), base_url="http://test"
        )
        self.addAsyncCleanup(self.client.aclose)
        self.body = {
            "request_id": "private-id",
            "live": False,
            "data": {
                "limit": "3",
                "note": "private-note",
                "token": "private-token",
                "data": "private-value",
            },
        }
        self.headers = {
            "Authorization": "Bearer private-A",
            "traceparent": "00-" + "a" * 32 + "-" + "b" * 16 + "-01",
        }

    async def authorize(self, key: str, query: Filter) -> Scope | None:
        await asyncio.sleep(0)
        ctx = current_request()
        assert ctx
        actor = {"private-A": "alice", "private-B": "bob"}.get(key)
        if not actor or (ctx.actor_id and query.limit == 0):
            return None
        return Scope(
            reader=actor, tenant_id="org", policy_version="1", topics=frozenset({"payments"})
        )

    def count(self, name: str, **labels: str) -> float:
        data = self.reader.get_metrics_data()
        assert data
        for resource in data.resource_metrics:
            for scope in resource.scope_metrics:
                for metric in scope.metrics:
                    if metric.name == "projection." + name and isinstance(metric.data, Sum):
                        return sum(
                            p.value
                            for p in metric.data.data_points
                            if labels.items() <= (p.attributes or {}).items()
                        )
        raise AssertionError(name)

    def histogram(self, name: str) -> tuple[int, float]:
        data = self.reader.get_metrics_data()
        assert data
        for resource in data.resource_metrics:
            for scope in resource.scope_metrics:
                for metric in scope.metrics:
                    if metric.name == "projection." + name and isinstance(metric.data, Histogram):
                        (point,) = metric.data.data_points
                        return point.count, point.sum
        raise AssertionError(name)

    async def test_queue_depth_and_sequence_distance_are_distinct(self) -> None:
        scope = Scope(reader="r", policy_version="1", topics=frozenset({"payments"}))
        with self.signals.activate():
            async with aclosing(self.engine.watch(scope)) as stream:
                await anext(stream)
                self.engine.apply([edit("x", 1, "hidden", "other")])
                self.engine.apply([edit("a", 1, "new")])
                self.assertEqual(self.histogram("subscriber.backlog"), (1, 1))
                self.assertEqual(self.histogram("subscriber.sequence_lag"), (1, 2))
                self.engine.apply([edit("a", 2, "updated")])
                self.assertEqual(self.histogram("subscriber.backlog"), (2, 3))
                self.assertEqual(self.count("overflows"), 1)

    async def test_snapshot_counts_one_visible_commit_even_after_interruption(self) -> None:
        scope = Scope(reader="r", policy_version="1", topics=frozenset({"payments"}))
        with self.signals.activate(), Replica(Ticket) as local, closing(Journal(Ticket)) as journal:
            engine = Engine(journal, chunk_size=1)
            engine.apply([edit("a", 1, "open"), edit("b", 1, "closed")])
            async with aclosing(engine.catchup(scope)) as stream:
                local.apply(await anext(stream))
            self.assertIsNone(local.cursor)
            self.assertIsNone(local.get("a"))
            async for frame in engine.catchup(scope):
                local.apply(frame)
            self.assertEqual(local.cursor, engine.sync(scope).through)
            self.assertEqual(self.count("replica_commits"), 1)

    async def test_commit_latency_only_counts_new_successful_edits(self) -> None:
        scope = Scope(reader="r", policy_version="1", topics=frozenset({"payments"}))
        with self.signals.activate(), Replica(Ticket) as local:
            snapshot = self.engine.sync(scope)
            local.apply(snapshot, commit_started_ns=1)
            self.engine.apply([edit("a", 1, "new")])
            delta = self.engine.sync(scope, snapshot.through)
            with patch("projection_kit.replica.sqlite.time_ns", return_value=2_000_000):
                local.apply(delta, commit_started_ns=1_000_000)
                local.apply(delta, commit_started_ns=1_000_000)
                self.engine.apply([edit("a", 2, "changed")])
                local.apply(self.engine.sync(scope, delta.through), commit_started_ns=3_000_000)
            self.assertEqual(self.histogram("commit_to_replica.duration"), (1, 0.001))
            self.assertEqual(self.count("clock_skew"), 1)
            self.assertEqual(local.cursor, self.engine.sync(scope).through)

    async def test_isolation_redaction_and_correlation(self) -> None:
        a, b = await asyncio.gather(
            *(
                self.client.post(
                    "/v1/sync?private-query",
                    json=self.body,
                    headers={**self.headers, "Authorization": "Bearer private-" + k},
                )
                for k in "AB"
            )
        )
        finished = {e.context.request_id: e for e in self.events if e.event == "request.finished"}
        self.assertEqual(len(finished), 2)
        for response, actor in [(a, "alice"), (b, "bob")]:
            event = finished[response.headers["X-Request-ID"]]
            self.assertEqual((event.context.actor_id, event.context.tenant_id), (actor, "org"))
            self.assertEqual(event.context.trace_id, "a" * 32)
            self.assertEqual(event.arguments, {"limit": 3})
            self.assertEqual((event.frames, event.bytes_sent), (1, len(response.content)))
            self.assertIsNotNone(event.first_frame_seconds)
        self.assertIsNone(current_request())
        self.assertEqual(self.count("requests", outcome="complete"), 2)
        self.assertNotIn("private-", str(self.events))
        self.assertNotIn("alice", str(self.reader.get_metrics_data()))
        self.assertNotIn("private-", str([s.to_json() for s in self.spans.get_finished_spans()]))

    async def test_denial_validation_and_revocation(self) -> None:
        await self.client.post("/v1/sync", json=self.body)
        await self.client.post("/v1/sync", json={})
        for e in self.events:
            self.assertIsNone(e.context.actor_id)
            self.assertFalse(e.arguments)
        body = {
            **self.body,
            "data": {"limit": 0, "note": "x", "token": "x", "data": "x"},
            "live": True,
        }
        await self.client.post("/v1/sync", json=body, headers=self.headers)
        self.assertEqual(
            [(e.status, e.outcome) for e in self.events if e.event == "request.finished"],
            [(401, "denied"), (422, "invalid"), (200, "access_changed")],
        )
        self.assertEqual(self.count("subscribers.active"), 0)

    async def live_request(self, app: ASGIApp, send: Send, resume: Resume | None = None) -> None:
        body = json.dumps(
            {**self.body, "live": True, "resume": resume.model_dump() if resume else None}
        ).encode()
        await app(
            {
                "type": "http",
                "asgi": {"spec_version": "2.4"},
                "method": "POST",
                "path": "/v1/sync",
                "query_string": b"",
                "headers": [
                    (b"authorization", b"Bearer private-A"),
                    (b"content-type", b"application/json"),
                ],
            },
            receive_once(body),
            send,
        )

    async def test_background_context(self) -> None:
        previous = telemetry()
        seen: asyncio.Queue[Telemetry] = asyncio.Queue()

        async def scan() -> int:
            seen.put_nowait(telemetry())
            if asyncio.current_task() is not parent:
                await asyncio.Event().wait()
            return 0

        async def source() -> AsyncGenerator[Telemetry]:
            yield telemetry()

        parent = asyncio.current_task()
        registry = ProjectionRegistry()
        first = Poller[Ticket](Mock(generation="one"), Mock())
        second = Poller[Ticket](Mock(generation="two"), Mock())
        registry.register("tickets", first)
        with self.signals.activate(), patch.object(Poller, "scan", side_effect=scan):
            async with (
                asyncio.timeout(3),
                registry.running(),
                second.running(),
                aclosing(merge({"tickets": source()})) as messages,
            ):
                self.assertIs((await anext(messages)).item, self.signals)
                for _ in range(3):
                    self.assertIs(await seen.get(), self.signals)
        self.assertIs(telemetry(), previous)

    async def test_shutdown_sqlite(self) -> None:
        with TemporaryDirectory() as directory:
            await self.check_shutdown(SQLite(path=f"{directory}/source.db"))

    @unittest.skipUnless(os.getenv("PG_TEST_URL"), "requires disposable PostgreSQL")
    @pytest.mark.database
    async def test_shutdown_postgresql(self) -> None:
        await self.check_shutdown(
            Server(
                kind="postgresql", url=SecretStr(os.environ["PG_TEST_URL"]), partition=uuid4().hex
            )
        )

    @unittest.skipUnless(os.getenv("MYSQL_TEST_URL"), "requires disposable MySQL")
    @pytest.mark.database
    async def test_shutdown_mysql(self) -> None:
        await self.check_shutdown(
            Server(kind="mysql", url=SecretStr(os.environ["MYSQL_TEST_URL"]), partition=uuid4().hex)
        )

    async def check_shutdown(self, backend: SQLite | Server) -> None:
        """Cancel with one chunk staged and the second blocked at the socket."""
        fetching = asyncio.Event()
        blocked = asyncio.Event()

        class PausedSource:
            async def fetch(self, since: int, until: int, token: str | None) -> Page[Ticket]:
                fetching.set()
                await asyncio.Event().wait()
                raise AssertionError("fetch must be cancelled")

        signing_key = os.urandom(32)

        def service(engine: Projection[Ticket]) -> ASGIApp:
            return create_app(
                engine,
                Filter,
                self.authorize,
                identify=identify,
                signing_key=signing_key,
                audit_sink=self.events.append,
                signals=self.signals,
            )

        async def catch_up(app: ASGIApp, replica: Replica[Ticket]) -> None:
            request = {
                **self.body,
                "resume": replica.resume.model_dump() if replica.resume else None,
            }
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as client:
                response = await client.post(
                    "http://test/v1/sync", json=request, headers=self.headers
                )
            response.raise_for_status()
            for line in response.text.splitlines():
                if line.startswith("data: "):
                    message = ResponseEnvelope[Ticket].model_validate_json(line[6:])
                    replica.apply(message.data, resume=message.resume)

        loop = asyncio.get_running_loop()
        original = loop.run_in_executor
        workers: dict[str, list[Telemetry]] = {}

        def observe(
            executor: Executor | None, fn: Callable[..., Any], *args: Any
        ) -> asyncio.Future[Any]:
            # Flatten both to_thread's partial and direct executor submissions.
            call = partial(fn, *args)
            if not isinstance(getattr(call.func, "__self__", None), Context) or not call.args:
                return original(executor, fn, *args)
            target, *rest = call.args

            def run() -> Any:
                workers.setdefault(getattr(target, "__name__", ""), []).append(telemetry())
                return target(*rest, **call.keywords)

            return original(executor, call.func, run)

        with (
            TemporaryDirectory() as directory,
            self.signals.activate(),
            patch.object(loop, "run_in_executor", observe),
        ):
            settings = Settings(backend=backend, capacity=1, retention=1, chunk_size=1)
            path = f"{directory}/reader.db"
            async with (
                asyncio.timeout(5),
                open_projection(Ticket, settings, initialize=True) as engine,
            ):
                app = service(engine)
                view = Scope(reader="probe", policy_version="1", topics=frozenset())
                await build_index(engine, view, engine.head, [])
                await engine.commit([edit("A", 1, "open")], mark=1)
                with closing(Replica(Ticket, path)) as replica:
                    await catch_up(app, replica)
                    receipt = replica.resume
                    assert receipt is not None
                    self.assertEqual(receipt.cursor.seq, 1)
                    await engine.commit([edit("A", 2, "closed"), edit("B", 1, "open")], mark=2)

                    async def send(message: Message) -> None:
                        if message["type"] != "http.response.body":
                            return
                        data = message["body"].split(b"data: ", 1)[1]
                        frame = ResponseEnvelope[Ticket].model_validate_json(data)
                        chunk = frame.data.chunk
                        assert chunk is not None
                        if chunk.final:
                            self.assertIsNotNone(frame.resume)
                            blocked.set()
                            await asyncio.Event().wait()
                        else:
                            self.assertIsNone(frame.resume)
                            replica.apply(frame.data)

                    async with asyncio.TaskGroup() as tasks:
                        polling = tasks.create_task(Poller(engine, PausedSource()).run())
                        streaming = tasks.create_task(self.live_request(app, send, receipt))
                        await fetching.wait()
                        await blocked.wait()
                        self.assertEqual(self.count("subscribers.active"), 1)
                        self.assertEqual(replica.resume, receipt)
                        self.assertEqual(replica.get("A"), edit("A", 1, "open").row)
                        self.assertIsNone(replica.get("B"))
                        polling.cancel()
                        streaming.cancel()
                    self.assertTrue(polling.cancelled())
                    self.assertTrue(streaming.cancelled())
                    self.assertEqual(engine.watermark, 2)
                    self.assertEqual(self.count("subscribers.active"), 0)
                    audit = self.events[-1]
                    self.assertEqual((audit.outcome, audit.frames), ("cancelled", 1))
                    self.assertFalse(
                        any(t.get_name().startswith("projection:") for t in asyncio.all_tasks())
                    )

            async with asyncio.timeout(5), open_projection(Ticket, settings) as restarted:
                self.assertEqual(restarted.watermark, 2)
                with closing(Replica(Ticket, path)) as reopened:
                    self.assertEqual(reopened.resume, receipt)
                    self.assertEqual(reopened.get("A"), edit("A", 1, "open").row)
                    self.assertIsNone(reopened.get("B"))
                    await catch_up(service(restarted), reopened)
                    self.assertEqual(reopened.get("A"), edit("A", 2, "closed").row)
                    self.assertEqual(reopened.get("B"), edit("B", 1, "open").row)
                    assert reopened.resume is not None
                    self.assertEqual(reopened.resume.cursor.seq, 3)

        expected = {"resolve"} if isinstance(backend, SQLite) else {"write", "readline"}
        for name in expected | {"build"}:
            self.assertIn(name, workers)
            for active in workers[name]:
                self.assertIs(active, self.signals)

    async def test_broken_socket_closes_reader_without_counting_frame(self) -> None:
        async def send(message: Message) -> None:
            if message["type"] == "http.response.body":
                raise BrokenPipeError()

        try:
            await self.live_request(self.app, send)
        except* (ClientDisconnect, BrokenPipeError):
            # Starlette versions differ in wrapping socket errors in an exception group.
            pass
        else:
            self.fail("expected socket failure")
        last = self.events[-1]
        self.assertEqual((last.outcome, last.frames, last.bytes_sent), ("disconnected", 0, 0))
        self.assertEqual(self.count("subscribers.active"), 0)
        self.assertIsNone(current_request())

    async def test_unexpected_failure_keeps_correlation(self) -> None:
        async def fail(key: str, query: Filter) -> Scope:
            raise RuntimeError("private-cause")

        app = create_app(
            self.engine,
            Filter,
            fail,
            identify=identify,
            signing_key=os.urandom(32),
            audit_sink=self.events.append,
            signals=self.signals,
        )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            response = await client.post("/v1/sync", json=self.body, headers=self.headers)
        self.assertEqual(response.status_code, 500)
        self.assertEqual(response.headers["X-Request-ID"], self.events[-1].context.request_id)
        self.assertEqual(self.events[-1].outcome, "internal_error")
        self.assertNotIn(
            "private-",
            response.text
            + str(self.events)
            + str([s.to_json() for s in self.spans.get_finished_spans()]),
        )

    def capture_logs(self, handler: logging.Handler) -> None:
        logger = logging.getLogger("projection_kit")
        self.addCleanup(logger.setLevel, logger.level)
        self.addCleanup(setattr, logger, "propagate", logger.propagate)
        self.addCleanup(logger.removeHandler, handler)
        if handler.formatter is None:
            handler.setFormatter(JsonFormatter())
            handler.addFilter(ContextFilter())
        configure_logging(handler, level=logging.DEBUG)

    async def test_disabled_audit_skips_construction_without_losing_metrics(self) -> None:
        audit = logging.getLogger("projection_kit.audit")
        self.addCleanup(audit.setLevel, audit.level)
        for sink, level in ((None, logging.INFO), (log_audit, logging.WARNING)):
            audit.setLevel(level)
            app = create_app(
                self.engine,
                Filter,
                self.authorize,
                identify=identify,
                signing_key=os.urandom(32),
                signals=self.signals,
                audit_sink=sink,
            )
            with (
                patch("projection_kit.observability.middleware.AuditEvent") as event,
                patch("projection_kit.observability.middleware.arguments") as arguments,
            ):
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app), base_url="http://test"
                ) as client:
                    response = await client.post("/v1/sync", json=self.body, headers=self.headers)
                self.assertEqual(response.status_code, 200)
                self.assertIn("x-request-id", response.headers)
                event.assert_not_called()
                arguments.assert_not_called()
        self.assertEqual(self.count("requests"), 2)

    def test_host_handler_is_unchanged_and_attached_once(self) -> None:
        buf = StringIO()
        handler = logging.StreamHandler(buf)
        formatter = logging.Formatter("host %(message)s")
        handler.setFormatter(formatter)
        gate = logging.Filter("projection_kit.publication.engine")
        handler.addFilter(gate)
        handler.setLevel(logging.INFO)
        self.capture_logs(handler)
        configure_logging(handler)
        self.assertIs(handler.formatter, formatter)
        self.assertEqual(handler.filters, [gate])
        self.assertEqual(handler.level, logging.INFO)
        logging.getLogger("projection_kit.publication.engine").info("accepted")
        logging.getLogger("projection_kit.storage.sql").info("ignored")
        self.assertEqual(buf.getvalue(), "host accepted\n")

    def test_throttle_distinguishes_failures_and_reports_skips(self) -> None:
        logger = logging.getLogger("projection_kit.test")
        with (
            self.assertLogs(logger, "WARNING") as captured,
            patch("projection_kit.observability.logs.monotonic", side_effect=[10, 11, 12, 70]),
        ):
            for error in (TimeoutError(), TimeoutError(), ConnectionError(), TimeoutError()):
                failure(logger, "stream.failed", error, will_retry=True)
        self.assertEqual(len(captured.records), 3)
        self.assertEqual(vars(captured.records[-1])["suppressed"], 1)

    def test_default_stderr_is_idempotent_and_preserves_root(self) -> None:
        from projection_kit.observability.logs import _stderr

        package = logging.getLogger("projection_kit")
        root = logging.getLogger()
        original = (root.level, root.handlers.copy())
        handler = _stderr()
        self.addCleanup(package.setLevel, package.level)
        self.addCleanup(setattr, package, "propagate", package.propagate)
        self.addCleanup(package.removeHandler, handler)
        buf = StringIO()
        with patch.object(handler, "stream", buf):
            configure_logging()
            configure_logging()
            logging.getLogger("projection_kit.publication.engine").info("once")
        self.assertEqual(json.loads(buf.getvalue())["message"], "once")
        self.assertEqual((root.level, root.handlers), original)

    async def test_failure_policy_before_and_after_headers(self) -> None:
        buf = StringIO()
        handler = logging.StreamHandler(buf)
        self.capture_logs(handler)
        configure_logging(handler)
        for stream in (False, True):
            for exc, retry in [
                (WriterUnavailable("private-db"), True),
                (RevisionConflict("private-row"), False),
            ]:
                buf.seek(0)
                buf.truncate()

                async def fail(
                    key: str, query: Filter, *, stream: bool = stream, exc: Exception = exc
                ) -> Scope | None:
                    ctx = current_request()
                    if stream and ctx and ctx.actor_id is None:
                        return await self.authorize(key, query)
                    raise exc from RuntimeError("private-cause")

                app = create_app(
                    self.engine,
                    Filter,
                    fail,
                    identify=identify,
                    signing_key=os.urandom(32),
                    signals=self.signals,
                )
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app), base_url="http://test"
                ) as client:
                    response = await client.post("/v1/sync", headers=self.headers, json=self.body)
                self.assertEqual(response.status_code, 200 if stream else (503 if retry else 500))
                payload = response.text.splitlines()[1][6:] if stream else response.text
                error = ErrorEnvelope.model_validate_json(payload)
                self.assertEqual(error.retryable, retry)
                self.assertEqual(error.code, "unavailable" if retry else "internal_error")
                self.assertNotIn("private-db", response.text)
                self.assertNotIn("private-row", response.text)
                self.assertNotIn("private-", buf.getvalue())
                records = [json.loads(line) for line in buf.getvalue().splitlines()]
                (event,) = [r for r in records if r["event"].endswith(".failed")]
                self.assertEqual(event["event"], "stream.failed" if stream else "request.failed")
                self.assertNotIn("actor_id", event["projection_context"])
                self.assertNotIn("tenant_id", event["projection_context"])
                self.assertEqual(event["error_code"], exc.code)
                self.assertEqual(event["retryable"], retry)
                self.assertEqual(event["cause_type"], "RuntimeError")
                self.assertIn("fail:", event["error_origin"])
                self.assertEqual(event["trace_id"], "a" * 32)
                self.assertNotIn("projection_trace", event)
                self.assertEqual(len(event["span_id"]), 16)
                self.assertEqual(
                    event["projection_context"]["request_id"], response.headers["X-Request-ID"]
                )
                self.assertEqual(records[-1]["audit"]["outcome"], error.code)

    async def test_handler_failure_does_not_change_commit_or_request(self) -> None:
        class Broken(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                raise OSError("private-handler")

        self.capture_logs(Broken())
        self.assertEqual(self.engine.apply([edit("T", 1, "open")]), 1)
        self.assertEqual(self.engine.head, 1)
        app = create_app(
            self.engine,
            Filter,
            self.authorize,
            identify=identify,
            signing_key=os.urandom(32),
            signals=self.signals,
        )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.post("/v1/sync", json=self.body, headers=self.headers)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.count("audit_failures"), 3)

    async def test_fatal_poll_logs_and_preserves_exception(self) -> None:
        buf = StringIO()
        self.capture_logs(logging.StreamHandler(buf))
        poller = Poller(self.engine, Fixture())
        exc = RevisionConflict("private-row")
        with (
            patch.object(poller, "scan", side_effect=exc),
            self.assertRaises(RevisionConflict) as caught,
        ):
            await poller.run()
        self.assertIs(caught.exception, exc)
        self.assertNotIn("private-", buf.getvalue())
        self.assertEqual(json.loads(buf.getvalue())["event"], "poll.failed")

    async def test_logging_and_sink_failure(self) -> None:
        buf = StringIO()
        self.capture_logs(logging.StreamHandler(buf))

        def broken(event: AuditEvent) -> None:
            raise ValueError("private-details")

        for sink in (log_audit, broken):
            app = create_app(
                self.engine,
                Filter,
                self.authorize,
                identify=identify,
                signing_key=os.urandom(32),
                signals=self.signals,
                audit_sink=sink,
            )
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                self.assertEqual(
                    (
                        await client.post("/v1/sync", json=self.body, headers=self.headers)
                    ).status_code,
                    200,
                )
        self.assertEqual(self.count("audit_failures"), 3)
        self.assertNotIn("private-", buf.getvalue())
        self.assertEqual(buf.getvalue().count('"event":"audit.failed"'), 1)
        self.assertEqual(
            json.loads(buf.getvalue().splitlines()[2])["audit"]["context"]["actor_id"], "alice"
        )

    async def check_writes(self, engine: Projection[Ticket]) -> None:
        item = edit("A", 2, "open")
        await engine.commit([item, item])
        await engine.commit([item])
        await engine.commit([edit("A", 1, "late")])
        with self.assertRaises(RevisionConflict):
            await engine.commit([edit("A", 2, "conflict")])
        await engine.commit([edit("A", 3, "closed"), edit("B", 1, "open")])
        self.assertEqual(self.count("db_writes"), 9)
        self.assertEqual(self.count("observations"), 6)
        for name in ["duplicates", "stale", "coalesced"]:
            self.assertEqual(self.count(name), 1)

    async def test_sqlite_poll_replay_and_replica(self) -> None:
        with self.signals.activate():
            await self.check_writes(self.engine)
            scope = Scope(reader="u", topics=frozenset({"payments"}), policy_version="1")
            frame = self.engine.sync(scope)
            replica = Replica(Ticket)
            self.addCleanup(replica.close)
            replica.apply(frame)
            self.engine.sync(scope, frame.through)
            await Poller(self.engine, Fixture()).scan()
            self.engine.sync(scope, frame.through)
            self.assertEqual(self.count("replay", source="ring"), 1)
            self.assertEqual(self.count("replay", source="snapshot"), 1)
            self.assertEqual(self.count("replica_commits"), 1)
            self.assertIn("projection.fetch", {s.name for s in self.spans.get_finished_spans()})

    async def check_server(self, env: str) -> None:
        if env not in os.environ:
            self.skipTest(env)
        db = database(os.environ[env])
        self.addAsyncCleanup(db.dispose)
        await install(db)
        key = uuid4().hex
        with self.signals.activate():
            async with writer(Ticket, db, key, retention=2, capacity=1) as engine:
                await self.check_writes(engine)
            async with writer(Ticket, db, key) as second:
                self.assertEqual(second.head, 3)
                self.assertEqual(self.count("writer_acquisitions", kind="reacquired"), 1)

    @pytest.mark.database
    async def test_pg(self) -> None:
        await self.check_server("PG_TEST_URL")

    @pytest.mark.database
    async def test_mysql(self) -> None:
        await self.check_server("MYSQL_TEST_URL")
