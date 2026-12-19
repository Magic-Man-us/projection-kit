"""Bounded measurements for the loopback runner. No telemetry exporter required."""

import asyncio
import json
import os
import sys
import tracemalloc
from collections import Counter
from math import ceil
from pathlib import Path
from time import perf_counter

from opentelemetry import metrics, trace

from projection_kit.observability import Telemetry
from projection_kit.observability.signals import Count


class Latency:
    """Nearest-rank percentiles in 0.1 ms buckets with an explicit overflow count."""

    def __init__(self) -> None:
        self.bins: Counter[int] = Counter()
        self.total = 0.0

    def add(self, ms: float) -> None:
        self.bins[min(60001, ceil(ms * 10))] += 1
        self.total += ms

    def drain(self) -> dict[str, float]:
        """Finish one measurement window without retaining previous observations."""
        result = self.summary()
        self.bins.clear()
        self.total = 0.0
        return result

    def summary(self) -> dict[str, float]:
        n = self.bins.total()
        if not n:
            return {"samples": 0}
        result = {"samples": n, "mean_ms": round(self.total / n, 3), "above_6s": self.bins[60001]}
        seen = 0
        for bucket, count in sorted(self.bins.items()):
            seen += count
            for p in (50, 95, 99):
                if seen * 100 >= p * n and bucket <= 60000:
                    result.setdefault(f"p{p}_ms", bucket / 10)
        return result


class LoadMetrics(Telemetry):
    def __init__(
        self,
        *,
        meter_provider: metrics.MeterProvider | None = None,
        tracer_provider: trace.TracerProvider | None = None,
    ) -> None:
        super().__init__(meter_provider=meter_provider, tracer_provider=tracer_provider)
        self.start = perf_counter()
        self.active = 0
        self.overflows = 0
        self.replay: Counter[str] = Counter()

    def count(self, name: Count, value: int = 1, **labels: str) -> None:
        if name == "replay":
            self.replay[labels["source"]] += value
        elif name == "overflows":
            self.overflows += value
        super().count(name, value, **labels)

    def subscribers(self, delta: int) -> None:
        self.active += delta
        super().subscribers(delta)

    def sample(self, phase: str, **fields: object) -> None:
        try:
            rss = int(Path("/proc/self/statm").read_text().split()[1]) * os.sysconf("SC_PAGE_SIZE")
        except OSError:
            rss = None
        print(
            json.dumps(
                dict(
                    phase=phase,
                    elapsed_s=round(perf_counter() - self.start, 3),
                    rss_bytes=rss,
                    traced_bytes=tracemalloc.get_traced_memory()[0]
                    if tracemalloc.is_tracing()
                    else None,
                    allocated_blocks=getattr(sys, "getallocatedblocks", lambda: None)(),
                    tasks=len(asyncio.all_tasks()),
                    subscribers=self.active,
                    overflows=self.overflows,
                    replay=self.replay,
                    **fields,
                )
            ),
            flush=True,
        )
