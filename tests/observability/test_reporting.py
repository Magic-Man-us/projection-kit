"""Exercise the SDK and real localhost OTLP/HTTP transport without external services."""

import os
import unittest
from contextlib import redirect_stdout
from http.server import BaseHTTPRequestHandler, HTTPServer
from io import StringIO
from threading import Thread
from unittest.mock import patch

import pytest
from opentelemetry import metrics, trace
from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import ExportMetricsServiceRequest
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest

from examples.tickets import Ticket, edit
from projection_kit.observability.reporting import reporting
from projection_kit.observability.signals import telemetry
from projection_kit.publication.engine import Engine
from projection_kit.storage.journal import Journal


@pytest.mark.integration
class ReportingTests(unittest.TestCase):
    def setUp(self) -> None:
        clean = {k: v for k, v in os.environ.items() if not k.startswith("OTEL_")}
        clean.update(OTEL_TRACES_SAMPLER="always_on", NO_PROXY="127.0.0.1", no_proxy="127.0.0.1")
        self.enterContext(patch.dict(os.environ, clean, clear=True))
        journal = Journal(Ticket)
        self.addCleanup(journal.close)
        self.engine = Engine(journal)

    def test_otlp_shutdown_and_host_isolation(self) -> None:
        received: dict[str, bytes] = {}

        class Receiver(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                received[self.path] = self.rfile.read(int(self.headers["Content-Length"]))
                self.send_response(200)
                self.send_header("Content-Type", "application/x-protobuf")
                self.end_headers()

            def log_message(self, format: str, *args: object) -> None:
                pass

        server = HTTPServer(("127.0.0.1", 0), Receiver)
        self.addCleanup(server.server_close)
        thread = Thread(target=server.serve_forever, args=(0.01,), daemon=True)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        os.environ.update(
            OTEL_SERVICE_NAME="test-projection",
            OTEL_EXPORTER_OTLP_ENDPOINT=f"http://127.0.0.1:{server.server_port}",
        )
        host = metrics.get_meter_provider(), trace.get_tracer_provider()
        original = telemetry()
        with reporting() as signals:
            self.assertIs(telemetry(), signals)
            signals._queued(2, 4)
            signals._utilization(0.5)
            for elapsed in (0.000005, 0.001, 0.010):
                signals._seconds("delivery", elapsed)
            self.engine.apply([edit("sensitive-key", 1, "sensitive-value")])
        self.assertIs(telemetry(), original)
        self.assertEqual(host, (metrics.get_meter_provider(), trace.get_tracer_provider()))
        self.assertEqual(set(received), {"/v1/traces", "/v1/metrics"})
        spans = ExportTraceServiceRequest.FromString(received["/v1/traces"])
        points = ExportMetricsServiceRequest.FromString(received["/v1/metrics"])
        self.assertIn("projection.commit", str(spans))
        self.assertIn("projection.db_writes", str(points))
        by_name = {
            metric.name: metric
            for resource in points.resource_metrics
            for scope in resource.scope_metrics
            for metric in scope.metrics
        }
        point = by_name["projection.delivery.duration"].histogram.data_points[0]
        self.assertEqual(sum(n > 0 for n in point.bucket_counts), 3)
        for name, boundary in (
            ("ring.utilization", 0.95),
            ("subscriber.backlog", 1024),
            ("subscriber.sequence_lag", 1024),
        ):
            histogram = by_name["projection." + name].histogram
            self.assertIn(boundary, histogram.data_points[0].explicit_bounds)
        self.assertIn("projection.fingerprint.duration", by_name)
        for data in (spans, points):
            self.assertIn("test-projection", str(data))
            self.assertNotIn("sensitive-", str(data))

    def test_console_selective_export_and_exception_cleanup(self) -> None:
        original = telemetry()
        os.environ.update(OTEL_METRICS_EXPORTER="console", OTEL_TRACES_EXPORTER="none")
        output = StringIO()
        with self.assertRaisesRegex(RuntimeError, "stop"), redirect_stdout(output), reporting():
            self.engine.apply([edit("a", 1, "x")])
            raise RuntimeError("stop")
        self.assertIn("projection.changes", output.getvalue())
        self.assertNotIn("span_id", output.getvalue())
        self.assertIs(telemetry(), original)

    def test_disabled_and_invalid_configuration(self) -> None:
        os.environ["OTEL_EXPORTER_OTLP_PROTOCOL"] = "grpc"
        with self.assertRaisesRegex(ValueError, "http/protobuf"), reporting():
            self.fail("unsupported protocol")
        os.environ["OTEL_SDK_DISABLED"] = "true"
        output = StringIO()
        with redirect_stdout(output), reporting("console"):
            self.engine.apply([edit("a", 1, "x")])
        self.assertEqual(output.getvalue(), "")
