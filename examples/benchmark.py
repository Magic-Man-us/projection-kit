"""Measure app-level fan-out. No network, upstream wait, disk fsync or browser."""

import asyncio
from collections.abc import AsyncGenerator
from statistics import mean, quantiles
from time import perf_counter_ns, process_time

from examples.tickets import Ticket, edit
from projection_kit import Scope
from projection_kit.contracts.models import Frame, Resume
from projection_kit.publication.engine import Engine
from projection_kit.replica.sqlite import Replica
from projection_kit.storage.journal import Journal


def snapshot_samples() -> None:
    """Print warmed CPU milliseconds for unsigned and signed SQLite snapshot installs."""
    with Journal(Ticket) as journal:
        engine = Engine(journal)
        engine.apply([edit(f"row{i}", 1, "open") for i in range(2000)])
        frame = engine.sync(Scope(reader="me", policy_version="1", topics=frozenset({"payments"})))
        assert len(frame.upserts) == 2000
        for signed in (False, True):
            samples = []
            for _ in range(11):
                with Replica(Ticket) as replica:
                    receipt = Resume(cursor=frame.through, signature="a" * 64) if signed else None
                    start = process_time()
                    replica.apply(frame, resume=receipt)
                    samples.append(round(1000 * (process_time() - start), 1))
                    assert replica.cursor == frame.through
            print("signed", signed, samples[1:])


async def measure(groups: int, samples: int = 100) -> None:
    journal = Journal(Ticket)
    engine = Engine(journal)
    streams: list[AsyncGenerator[Frame[Ticket]]] = []
    replicas: list[Replica[Ticket]] = []
    results = []
    started_ns = 0

    async def receive(index: int) -> float:
        frame = await anext(streams[index])
        replicas[index].apply(frame)
        return (perf_counter_ns() - started_ns) / 1e6

    try:
        for i in range(100):
            scope = Scope(reader=str(i), policy_version="v1", topics=frozenset({str(i % groups)}))
            stream = engine.watch(scope)
            streams.append(stream)
            local = Replica(Ticket)
            replicas.append(local)
            local.apply(await anext(stream))
        for revision in range(samples + 10):
            tasks = [asyncio.create_task(receive(i)) for i in range(0, 100, groups)]
            await asyncio.sleep(0)
            row = edit("T2", revision, str(revision), "0")
            started_ns = perf_counter_ns()
            engine.apply([row])
            timings = await asyncio.gather(*tasks)
            if revision >= 10:
                results.extend(timings)
        print(
            f"{100 // groups} matches, {len(results)} recipient samples, "
            f"mean {mean(results):.3f} ms, p95 {quantiles(results, n=100, method='inclusive')[94]:.3f} ms"
        )
    finally:
        for stream in streams:
            await stream.aclose()
        for local in replicas:
            local.close()
        journal.close()


if __name__ == "__main__":
    for group_count in (10, 1):
        asyncio.run(measure(group_count))
