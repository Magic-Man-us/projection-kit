"""Loopback SSE benchmark. Only run against a disposable database."""

import asyncio
import gc
import os
import platform
import secrets
import socket
import tracemalloc
from contextlib import ExitStack, aclosing, closing
from time import perf_counter
from uuid import uuid4

import httpx
import uvicorn
from fastapi import Request
from fastapi.security import HTTPBearer
from pydantic import BaseModel

from examples.load_metrics import Latency, LoadMetrics
from examples.tickets import Ticket, edit
from projection_kit import Projection, Scope
from projection_kit.configuration.timing import StreamSettings
from projection_kit.contracts.wire import ResponseEnvelope
from projection_kit.publication.engine import Engine
from projection_kit.replica.sqlite import Replica
from projection_kit.storage.journal import Journal
from projection_kit.storage.server import database, install
from projection_kit.storage.sql import writer
from projection_kit.transport.api import create_app


class Query(BaseModel):
    pass


async def verify(
    engine: Projection[Ticket], scopes: list[Scope], replicas: list[Replica[Ticket]]
) -> None:
    """Compare all keys and payloads once per replica, sharing a fresh read per topic set."""
    for topics in {s.topics for s in scopes}:
        scope = next(s for s in scopes if s.topics == topics)
        async with aclosing(engine.catchup(scope)) as frames:
            expected = {row.key: row async for frame in frames for row in frame.upserts}
        for grant, local in zip(scopes, replicas, strict=True):
            if grant.topics != topics:
                continue
            size = local.db.execute("SELECT count(*) FROM items").fetchone()[0]
            if size != len(expected) or any(local.get(k) != v for k, v in expected.items()):
                raise RuntimeError(f"divergent replica {grant.reader}")


async def measure(
    engine: Projection[Ticket],
    seconds: int,
    readers: int = 100,
    rate: int = 20,
    *,
    groups: int = 10,
    metrics: LoadMetrics,
) -> None:
    if groups not in (1, 10):
        raise ValueError("Use 1 or 10 topic groups")
    share_payloads = os.getenv("LOAD_SHARE_PAYLOADS") == "1"
    metrics.sample(
        "warmup",
        groups=groups,
        share_payloads=share_payloads,
        readers=readers,
        seconds=seconds,
        rate=rate,
        python=platform.python_version(),
        platform=platform.platform(),
    )
    tokens = {
        secrets.token_hex(16): Scope(
            reader=str(i), policy_version="1", topics=frozenset({str(i % groups)})
        )
        for i in range(readers)
    }

    scheme = HTTPBearer(auto_error=False)

    async def identify(request: Request) -> str | None:
        value = await scheme(request)
        return value.credentials if value and value.credentials in tokens else None

    async def auth(reader: str, query: Query) -> Scope | None:
        return tokens.get(reader)

    app = create_app(
        engine,
        Query,
        auth,
        identify=identify,
        signing_key=os.urandom(32),
        timing=StreamSettings(heartbeat=5),
        signals=metrics,
        share_payloads=share_payloads,
    )
    for offset in range(0, 6000, 100):
        await engine.commit(
            [edit(f"item{i}", 1, "open", str(i % groups)) for i in range(offset, offset + 100)]
        )
    # Reapply the same page to check the no-op path before load.
    duplicate = [edit(f"item{i}", 1, "open", str(i % groups)) for i in range(100)]
    for _ in range(30):
        if await engine.commit(duplicate) != 0:
            raise RuntimeError("duplicate published")
    server = uvicorn.Server(
        uvicorn.Config(app, log_level="error", lifespan="off", timeout_graceful_shutdown=3)
    )
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    url = f"http://127.0.0.1:{sock.getsockname()[1]}/v1/sync"
    serving = asyncio.create_task(server.serve(sockets=[sock]))
    # Reject lag beyond the measurement window instead of retaining the entire run.
    times: dict[int, float] = {}
    live, replay, paused = Latency(), Latency(), Latency()
    window = Latency()
    cycle = min(60, seconds) * rate
    resumes = 0
    pauses = 0
    ready = [asyncio.Event() for _ in range(readers)]
    total = seconds * rate

    async def consume(client: httpx.AsyncClient, i: int, token: str) -> None:
        nonlocal resumes, pauses
        local = replicas[i]
        key = f"item{i % groups}"
        next_pause = cycle // 3
        while True:
            receipt = local.resume
            request = {
                "request_id": str(i),
                "data": {},
                "resume": receipt.model_dump() if receipt else None,
            }
            async with client.stream(
                "POST",
                url,
                json=request,
                headers={"Authorization": "Bearer " + token, "X-Projection-Timing": "v1"},
            ) as response:
                response.raise_for_status()
                async for line in response.aiter_lines():
                    if not line.startswith("data: "):
                        continue
                    message = ResponseEnvelope[Ticket].model_validate_json(line[6:])
                    frame = message.data
                    local.apply(
                        frame, resume=message.resume, commit_started_ns=message.commit_started_ns
                    )
                    if not message.resume:
                        continue
                    if frame.start is None:
                        if receipt or local.db.execute("select count(*) from items").fetchone() != (
                            6000 // groups,
                        ):
                            raise RuntimeError("unexpected snapshot")
                        ready[i].set()
                        continue
                    for row in frame.upserts:
                        if row.key != key:
                            raise RuntimeError("wrong recipient")
                        tick = int(row.value.status)
                        if tick not in times:
                            raise RuntimeError("delivery outside 4096-edit timing window")
                        age = (perf_counter() - times[tick]) * 1000
                        if receipt:
                            resumes += 1
                            replay.add(age)
                            if local.resume != message.resume or local.get(key) != row:
                                raise RuntimeError("replayed row or signed receipt did not commit")
                            receipt = None
                        elif i == 1:
                            paused.add(age)
                        else:
                            live.add(age)
                            window.add(age)
                        if tick >= total - groups:
                            return
                        if (
                            i < 2
                            and next_pause <= tick < total - rate - groups
                            and next_pause // cycle < total // cycle
                        ):
                            next_pause += cycle
                            if i == 0:
                                break
                            pauses += 1
                            await asyncio.sleep(1)
                    else:
                        continue
                    break
            await asyncio.sleep(1)

    async def run() -> None:
        async with asyncio.timeout(seconds * 2 + 120):
            while not server.started:
                if serving.done():
                    await serving
                    raise RuntimeError("server failed")
                await asyncio.sleep(0.01)
            async with (
                httpx.AsyncClient(
                    timeout=45, trust_env=False, limits=httpx.Limits(max_connections=readers + 5)
                ) as client,
                asyncio.TaskGroup() as group,
            ):
                start = perf_counter()
                for i, token in enumerate(tokens):
                    group.create_task(consume(client, i, token))
                await asyncio.gather(*(e.wait() for e in ready))
                metrics.sample("ready", setup_s=round(perf_counter() - start, 3))
                if os.getenv("LOAD_TRACE") == "1":
                    tracemalloc.start()
                begin = perf_counter()
                for tick in range(total):
                    await asyncio.sleep(max(0, begin + tick / rate - perf_counter()))
                    if tick % cycle == 0:
                        metrics.sample(
                            "steady", edits=tick, live=live.summary(), window=window.drain()
                        )
                    times.pop(tick - 4096, None)
                    times[tick] = perf_counter()
                    await engine.commit(
                        [edit(f"item{tick % groups}", tick + 2, str(tick), str(tick % groups))]
                    )
        if resumes != total // cycle or pauses != resumes or engine.head != 6000 + total:
            raise RuntimeError("recovery or head mismatch")
        metrics.sample(
            "drained",
            live_s=round(perf_counter() - begin, 3),
            live=live.summary(),
            window=window.drain(),
            reconnect=replay.summary(),
            pause_reader=paused.summary(),
            pauses=pauses,
        )

    try:
        with ExitStack() as stack, metrics.activate():
            replicas = [stack.enter_context(closing(Replica(Ticket))) for _ in tokens]
            await run()
            await verify(engine, list(tokens.values()), replicas)
    finally:
        server.should_exit = True
        await serving
        sock.close()
    verified = len(replicas)
    replicas.clear()
    gc.collect()
    metrics.sample("cooldown", verified=verified)
    if metrics.active:
        raise RuntimeError("subscriber leak")


async def main(metrics: LoadMetrics | None = None) -> None:
    metrics = metrics or LoadMetrics()
    groups = int(os.getenv("LOAD_GROUPS", "10"))
    seconds = int(os.getenv("LOAD_SECONDS", "60"))
    if seconds < 4:
        raise ValueError("minimum 4 seconds")
    url = os.getenv("LOAD_DATABASE_URL")
    if url:
        db = database(url)
        try:
            await install(db)
            async with writer(Ticket, db, uuid4().hex, capacity=16) as owner:
                await measure(owner, seconds, groups=groups, metrics=metrics)
        finally:
            await db.dispose()
    else:
        journal = Journal(Ticket, os.environ.get("LOAD_SQLITE_PATH", ":memory:"))
        try:
            await measure(Engine(journal, capacity=16), seconds, groups=groups, metrics=metrics)
        finally:
            journal.close()


if __name__ == "__main__":
    asyncio.run(main())
