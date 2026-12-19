"""Repeat the loopback load with SDK aggregation and sampled spans, without network export."""

import asyncio
import os

from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.sampling import ALWAYS_ON
from opentelemetry.trace import NoOpTracerProvider

from examples.load import main
from examples.load_metrics import LoadMetrics


def run() -> None:
    reader = InMemoryMetricReader()
    meters = MeterProvider(metric_readers=[reader])
    traces = (
        NoOpTracerProvider()
        if os.getenv("OTEL_TRACES_EXPORTER") == "none"
        else TracerProvider(sampler=ALWAYS_ON)
    )
    try:
        metrics = LoadMetrics(meter_provider=meters, tracer_provider=traces)
        with metrics.activate():
            asyncio.run(main(metrics))
        data = reader.get_metrics_data()
        if data is None:
            raise RuntimeError("no metrics collected")
        names = {
            m.name
            for resource in data.resource_metrics
            for scope in resource.scope_metrics
            for m in scope.metrics
        }
        required = {
            "projection.frames",
            "projection.changes",
            "projection.replica_commits",
            "projection.frame.duration",
            "projection.fingerprint.duration",
            "projection.subscriber.backlog",
            "projection.subscriber.sequence_lag",
            "projection.commit_to_replica.duration",
        }
        if missing := required - names:
            raise RuntimeError(f"Missing workload metrics {sorted(missing)}")
    finally:
        if isinstance(traces, TracerProvider):
            traces.shutdown()
        meters.shutdown()


if __name__ == "__main__":
    run()
