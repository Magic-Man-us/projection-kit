"""Optional process entry point for applications without an existing OpenTelemetry SDK."""

import os
import sys
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from typing import Literal

from .signals import _DEPTH, _SECONDS, _UTILIZATION, Telemetry

__all__ = ["reporting"]

type Exporter = Literal["otlp", "console", "none"]


def _destination(signal: Literal["METRICS", "TRACES"], override: Exporter | None) -> Exporter:
    key = f"OTEL_{signal}_EXPORTER"
    value = override if override is not None else os.getenv(key, "otlp").strip().lower()
    if value == "otlp":
        protocol = os.getenv(
            f"OTEL_EXPORTER_OTLP_{signal}_PROTOCOL",
            os.getenv("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf"),
        )
        if protocol != "http/protobuf":
            raise ValueError(
                "reporting() supports OTLP http/protobuf. Supply host providers for other protocols."
            )
        return "otlp"
    if value == "console":
        return "console"
    if value == "none":
        return "none"
    raise ValueError(f"Choose otlp, console or none for {key}")


@contextmanager
def reporting(exporter: Exporter | None = None) -> Iterator[Telemetry]:
    """Activate private providers for this scope and its child tasks. Call once around the host.

    Args:
        exporter: Select otlp, console or none. Omit to honor environment settings.

    Yields:
        The active telemetry configuration. Leave the context after stopping its workers
        so owned exporters can finish.

    Raises:
        ImportError: The selected exporters need the telemetry extra.
        ValueError: An exporter or OTLP protocol is unsupported.
    """
    from opentelemetry.metrics import NoOpMeterProvider
    from opentelemetry.trace import NoOpTracerProvider

    disabled = os.getenv("OTEL_SDK_DISABLED", "").strip().lower() == "true"
    metrics = "none" if disabled else _destination("METRICS", exporter)
    traces = "none" if disabled else _destination("TRACES", exporter)
    if metrics == traces == "none":
        signals = Telemetry(
            meter_provider=NoOpMeterProvider(), tracer_provider=NoOpTracerProvider()
        )
        with signals.activate():
            yield signals
        return

    try:
        from opentelemetry.sdk.metrics import MeterProvider
        from opentelemetry.sdk.metrics.export import (
            ConsoleMetricExporter,
            PeriodicExportingMetricReader,
        )
        from opentelemetry.sdk.metrics.view import ExplicitBucketHistogramAggregation, View
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor, ConsoleSpanExporter

        if metrics == "otlp":
            from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
        if traces == "otlp":
            from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    except ImportError as exc:
        raise ImportError("Install projection-kit[telemetry] to enable reporting()") from exc

    resource = Resource.create()
    with ExitStack() as stack:
        if metrics != "none":
            destination = (
                OTLPMetricExporter() if metrics == "otlp" else ConsoleMetricExporter(out=sys.stdout)
            )
            reader = PeriodicExportingMetricReader(destination)
            # Some supported SDKs ignore advisory bounds. Configure only our private provider.
            views = [
                View(
                    instrument_name=name,
                    aggregation=ExplicitBucketHistogramAggregation(boundaries=bounds),
                )
                for name, bounds in (
                    ("projection.*.duration", _SECONDS),
                    ("projection.ring.utilization", _UTILIZATION),
                    ("projection.subscriber.backlog", _DEPTH),
                    ("projection.subscriber.sequence_lag", _DEPTH),
                )
            ]
            meters = MeterProvider(
                metric_readers=[reader], resource=resource, shutdown_on_exit=False, views=views
            )
            stack.callback(meters.shutdown)
        if traces != "none":
            spans = TracerProvider(resource=resource, shutdown_on_exit=False)
            stack.callback(spans.shutdown)
            target = OTLPSpanExporter() if traces == "otlp" else ConsoleSpanExporter(out=sys.stdout)
            spans.add_span_processor(BatchSpanProcessor(target))
        signals = Telemetry(
            meter_provider=meters if metrics != "none" else NoOpMeterProvider(),
            tracer_provider=spans if traces != "none" else NoOpTracerProvider(),
        )
        with signals.activate():
            yield signals
