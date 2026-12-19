"""Exercise the same repair exchange used by the HTTP boundary."""

from contextlib import closing
from pathlib import Path

import pytest

from examples.tickets import Ticket, edit
from projection_kit import Row, Scope
from projection_kit.contracts.models import Resume
from projection_kit.merkle.tree import key_prefix
from projection_kit.publication.engine import Engine
from projection_kit.recovery.protocol import Offer, Patch, difference
from projection_kit.replica.sqlite import Replica
from projection_kit.storage.journal import Journal
from tests.support.host import identify
from tests.support.loopback import receive_once
from tests.support.merkle_reference import SCOPE, replica_tree, tree_from_rows

pytestmark = pytest.mark.integration


def test_same_sequence_damage_and_atomic_verification() -> None:
    with closing(Journal(Ticket)) as journal, closing(Replica(Ticket)) as local:
        engine = Engine(journal)
        engine.apply([edit(str(i), 1, "open") for i in range(300)])
        snapshot = engine.sync(SCOPE)
        receipt = Resume(cursor=snapshot.through, signature="a" * 64)
        local.apply(snapshot, resume=receipt)
        local.db.execute("UPDATE items SET payload='broken' WHERE key='1'")
        local.db.execute("UPDATE items SET payload=CAST(x'80' AS TEXT) WHERE key='4'")
        local.db.execute("DELETE FROM items WHERE key='2'")
        local.db.execute(
            "INSERT INTO items(key,payload,leaf_v1,prefix) "
            "SELECT 'extra',payload,leaf_v1,? FROM items WHERE key='3'",
            (key_prefix("extra"),),
        )
        local.db.commit()
        tree = tree_from_rows(snapshot.upserts)
        offer = Offer(
            request_id="q",
            projection="tickets",
            nonce="a" * 32,
            base=receipt.cursor,
            through=receipt.cursor,
            root=tree.root,
            branches=tree.branches,
        )
        proof = local._answer(offer)
        result = difference(tree, proof)
        assert result is not None
        keys, removes = result
        assert set(keys) == {"1", "2", "4"} and set(removes) == {"extra"}
        patch = Patch[Ticket](
            nonce=offer.nonce,
            request_id="q",
            projection="tickets",
            resume=receipt,
            upserts=tuple(r for r in snapshot.upserts if r.key in keys),
            removes=tuple(removes),
        )
        from projection_kit.contracts.errors import ReplayError

        with pytest.raises(ReplayError):
            local._repair(offer, patch.model_copy(update={"upserts": ()}))
        assert local.get("2") is None
        with pytest.raises(ReplayError, match="key"):
            local.get("extra")
        local._repair(offer, patch)
        assert local.get("extra") is None and local.get("1") and local.get("2")
        assert local.get("4") is not None
        assert local._answer(offer).leaves == {}

        # A change in a different branch after comparison must invalidate the patch.
        with local.db:
            local.db.execute("DELETE FROM items WHERE key='99'")
        with pytest.raises(ReplayError, match="root mismatch"):
            local._repair(offer, patch.model_copy(update={"upserts": (), "removes": ()}))
        assert local.resume == receipt
        assert difference(tree, local._answer(offer)) == (["99"], [])

        # A binary key cannot safely be removed with a text patch.
        with local.db:
            local.db.execute("UPDATE items SET key=CAST(key AS BLOB) WHERE key='1'")
        assert local._answer(offer).decline
        assert local.resume == receipt
        local.apply(snapshot, resume=receipt)
        assert local.get("1") and local.get("99")
        assert local._answer(offer).leaves == {}


@pytest.mark.parametrize(
    "mode",
    ["tiny", "dense", "repair", "refine", "verify", "decline", "revoked", "lost", "disconnect"],
)
@pytest.mark.parametrize("peer", ["portable", "python", "restored", "cold"])
def test_http_repair(mode: str, monkeypatch: pytest.MonkeyPatch, peer: str) -> None:
    """Intercept SSE at the ASGI send boundary while the response is still open."""
    import asyncio

    portable = peer == "portable"
    import httpx
    from pydantic import BaseModel
    from starlette.requests import ClientDisconnect
    from starlette.types import Message

    from projection_kit import Observation
    from projection_kit.contracts.wire import ResponseEnvelope
    from projection_kit.recovery.protocol import decline
    from projection_kit.transport.api import create_app

    class Query(BaseModel):
        pass

    from fastapi import Request

    async def host_reader(request: Request) -> str | None:
        reader = await identify(request)
        return "test" if reader == "rotated" else reader

    async def check() -> None:
        revoked = False

        async def authorize(token: str, q: Query) -> Scope | None:
            if revoked:
                return None
            return SCOPE.model_copy(update={"tenant_id": token})

        retention = 2 if peer == "restored" else 1
        with (
            closing(Journal(Ticket, retention=retention)) as j,
            closing(Replica(Ticket)) as replica,
        ):
            engine = Engine(j, capacity=1, chunk_size=50)
            app = create_app(engine, Query, authorize, identify=host_reader, signing_key=b"k" * 32)
            # A large stable row makes sparse repair worthwhile. Dense changes replace it too.
            description = "open" if mode == "tiny" else "open" * 2048
            engine.apply([edit(str(i), 1, description if i == 0 else "open") for i in range(30)])
            headers = {
                "Authorization": "Bearer test",
                "X-Projection-Repair": "v1" if portable else "py-v1",
            }
            refined = mode == "refine" and not portable
            if mode == "refine":
                headers["X-Projection-Refine"] = "v1"
                monkeypatch.setattr("projection_kit.recovery.protocol.REFINE_AT", 2)
            if portable:
                # Use the portable digest format in the SQLite test peer.
                from projection_kit.recovery.protocol import repair_digest

                monkeypatch.setattr(
                    "projection_kit.replica.sqlite.repair_digest",
                    lambda row, typed, digest: repair_digest(row, False, digest),
                )
            path = "/v1/sync"
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://local", headers=headers
            ) as http:
                body = {"request_id": "first", "data": {}, "live": False}
                first = await http.post(path, json=body)
                initial = ResponseEnvelope[Ticket].model_validate_json(
                    first.text.splitlines()[1][6:]
                )
                assert initial.resume
                replica.apply(initial.data, resume=initial.resume)
                if peer in ("cold", "restored"):
                    from projection_kit.recovery.index import IndexCache

                    engine._repairs = IndexCache()
                    if peer == "cold":
                        j.db.execute("DELETE FROM repair_views")
                        j.db.commit()
                if peer != "cold" and mode in ("repair", "verify", "disconnect", "revoked"):

                    def no_scan() -> None:
                        pytest.fail("attempted full snapshot for a warm offer")

                    monkeypatch.setattr(j, "rows", no_scan)
                if mode == "verify":
                    headers["X-Projection-Repair"] = "verify-v1" if portable else "py-verify-v1"
                    replica.db.execute("DELETE FROM items WHERE key='1'")
                    replica.db.commit()
                else:
                    engine.apply(
                        [
                            edit("1", 2, "fixed"),
                            edit("2", 2, "secret", "other"),
                            Observation[Ticket](key="3", revision=2, row=None),
                        ]
                    )
                if mode == "dense":
                    engine.apply([edit("0", 2, "done" * 2048)])
                head = engine.head
                request = http.build_request(
                    "POST",
                    path,
                    headers=headers,
                    json={
                        **body,
                        "request_id": "recover",
                        "resume": initial.resume.model_dump(mode="json"),
                    },
                )
                bad = await http.post(
                    path,
                    content=request.content,
                    headers={"Authorization": "Bearer another", "Content-Type": "application/json"},
                )
                assert bad.status_code == 409
                if mode == "lost":
                    monkeypatch.setattr("projection_kit.recovery.stream.ANSWER_SECONDS", 0.01)
                offer: Offer | None = None
                events: list[str] = []

                async def send(message: Message) -> None:
                    nonlocal revoked, offer
                    if message["type"] != "http.response.body" or not message.get("body"):
                        return
                    raw = message["body"].decode()
                    assert "secret" not in raw
                    event, data = raw.splitlines()[:2]
                    data = data.removeprefix("data: ")
                    events.append(event)
                    if event == "event: repair_offer":
                        offer = Offer.model_validate_json(data)
                        assert offer.through.seq == head
                        if mode == "disconnect":
                            raise OSError("closed")
                        if mode == "lost":
                            return
                        engine.apply([edit("1", 3, "later")])
                        if peer == "restored" and mode == "repair":
                            # Wrap the ring before answering. The journal still covers the offer.
                            engine.apply([edit("2", 3, "secret", "another")])
                            assert head < engine._ring.floor
                        reply = decline(offer) if mode == "decline" else replica._answer(offer)
                        payload = reply.model_dump(mode="json")
                        assert (
                            await http.post(
                                path, json=payload, headers={"Authorization": "Bearer another"}
                            )
                        ).status_code == 409
                        assert (
                            await http.post(path, json={**payload, "projection": "other"})
                        ).status_code == 409
                        # A new credential for the original principal can complete the repair.
                        rotated = await http.post(
                            path, json=payload, headers={"Authorization": "Bearer rotated"}
                        )
                        assert rotated.status_code == 200
                        assert (await http.post(path, json=payload)).status_code == 409
                        revoked = mode == "revoked"
                    elif event == "event: repair_patch":
                        assert offer and mode in ("repair", "verify", "refine")
                        patch = Patch[Ticket].model_validate_json(data)
                        assert [r.key for r in patch.upserts] == ["1"]
                        assert set(patch.removes) == (set() if mode == "verify" else {"2", "3"})
                        replica._repair(offer, patch)
                    elif event == "event: projection":
                        frame = ResponseEnvelope[Ticket].model_validate_json(data)
                        assert frame.data.start is None
                        replica.apply(frame.data, resume=frame.resume)
                    else:
                        assert mode == "revoked" and "access_changed" in data

                try:
                    await app(
                        {
                            "type": "http",
                            "asgi": {"spec_version": "2.4"},
                            "method": "POST",
                            "path": path,
                            "query_string": b"",
                            "headers": [(k.lower(), v) for k, v in request.headers.raw],
                        },
                        receive_once(request.content),
                        send,
                    )
                except* (ClientDisconnect, OSError):
                    assert mode == "disconnect"
                if mode == "tiny":
                    assert events == ["event: projection"]
                    assert replica.cursor == engine.sync(SCOPE).through
                    assert replica.get("1") == edit("1", 2, "fixed").row
                    return
                assert offer and events[0] == "event: repair_offer"
                if mode in ("revoked", "disconnect"):
                    assert replica.resume == initial.resume
                    assert (
                        await http.post(path, json=decline(offer).model_dump(mode="json"))
                    ).status_code == 409
                    return
                if refined:
                    assert events.pop(1) == "event: repair_offer"
                assert events[1:] == (
                    ["event: projection"]
                    if mode in ("lost", "decline", "dense")
                    else ["event: repair_patch"]
                )
                if peer != "cold" and mode in ("decline", "dense"):
                    # A declined warm offer takes a new consistent snapshot.
                    assert replica.cursor == engine.sync(SCOPE).through
                    assert replica.get("1") == edit("1", 3, "later").row
                    return
                assert replica.cursor == offer.through
                assert replica.get("1") == edit("1", 2, "open" if mode == "verify" else "fixed").row
                if mode != "lost":
                    replay = engine.sync(SCOPE, replica.cursor)
                    assert replay.start == head
                    replica.apply(replay)
                    assert replica.get("1") == edit("1", 3, "later").row

    asyncio.run(check())


@pytest.mark.benchmark
@pytest.mark.parametrize("count", [6000, 100000])
def test_single_edit_cost(count: int) -> None:
    """Time SQLite replay and cold repair separately. No transport or rendering."""
    import asyncio
    from contextlib import aclosing
    from time import perf_counter

    from projection_kit.recovery.stream import Session, repair

    async def measure(engine: Engine[Ticket], local: Replica[Ticket], changed: int) -> None:
        base = local.cursor
        assert base
        revision = 102 + changed
        for offset in range(0, changed, 500):
            engine.apply(
                edit(str(i), revision, f"done-{changed}")
                for i in range(offset, min(offset + 500, changed))
            )
        engine.apply([edit(k, revision, str(revision), "other") for k in ("x", "y")])
        session = Session({}, b"test", verify=False, typed=True)
        sent = received = 0
        patched = False
        part_offer = None
        start = perf_counter()
        async with aclosing(engine.catchup(SCOPE, base)) as frames:
            first = await anext(frames)
            assert first.start is None
            receipt = Resume(cursor=first.through, signature="b" * 64)
            async for part in repair(
                session, "", "test", base, engine, SCOPE, receipt, (first, frames)
            ):
                received += len(part.model_dump_json(round_trip=True).encode())
                if isinstance(part, Offer):
                    part_offer = part
                    response = local._answer(part)
                    sent += len(response.model_dump_json().encode())
                    assert session.accept(response)
                elif isinstance(part, Patch):
                    assert len(part.upserts) == changed
                    patched = True
                    assert part_offer
                    local._repair(part_offer, part)
                else:
                    local.apply(
                        part, resume=receipt if not part.chunk or part.chunk.final else None
                    )
        elapsed = (perf_counter() - start) * 1000
        assert local.resume == receipt
        if changed <= 1:
            assert patched
        print(f"{count=} cold_ms={elapsed:.3f} {changed=} {patched=} {sent=} {received=}")
        fresh = engine.sync(SCOPE)
        assert local.cursor == fresh.through
        assert {
            k: local.decode(v) for k, v in local.db.execute("SELECT key,payload FROM items")
        } == {r.key: r for r in fresh.upserts}
        del fresh
        replacement = 0
        start = perf_counter()
        async for frame in engine.catchup(SCOPE):
            replacement += len(frame.model_dump_json(round_trip=True).encode())
            local.apply(frame, resume=receipt if not frame.chunk or frame.chunk.final else None)
        elapsed = (perf_counter() - start) * 1000
        assert local.resume == receipt
        if patched:
            assert sent + received < replacement
        print(f"replace_ms={elapsed:.3f} snapshot_json={replacement}")

    with closing(Journal(Ticket, retention=1)) as journal, closing(Replica(Ticket)) as local:
        engine = Engine(journal, capacity=1)
        for offset in range(0, count, 500):
            engine.apply(edit(str(i), 1, "open") for i in range(offset, offset + 500))
        initial = engine.sync(SCOPE)
        local.apply(initial, resume=Resume(cursor=initial.through, signature="a" * 64))
        del initial

        # Interrupt any accidental bulk SQL scan on either side of a normal edit.
        ticks = 0

        def interrupt() -> int:
            nonlocal ticks
            ticks += 1
            return int(ticks >= 50)

        times = []
        for revision in range(2, 102):
            ticks = 0
            for db in (journal.db, local.db):
                db.set_progress_handler(interrupt, 100)
            try:
                change = edit("0", revision, str(revision))
                start = perf_counter()
                engine.apply([change])
                delta = engine.sync(SCOPE, local.cursor)
                local.apply(delta, resume=Resume(cursor=delta.through, signature="a" * 64))
                times.append((perf_counter() - start) * 1000)
            finally:
                for db in (journal.db, local.db):
                    db.set_progress_handler(None, 0)
            assert len(delta.upserts) == 1 and local.get("0") == change.row
        times.sort()
        print(f"{count=} edit_ms_p50_p95_p99={tuple(round(times[i], 3) for i in (49, 94, 98))}")
        for changed in (0, 1, count // 100, count):
            # Discard warm indexes between trials. Both paths target the same journal head.
            asyncio.run(measure(Engine(journal, capacity=1), local, changed))


def test_incremental_buckets_freeze_and_hide_unrelated_rows() -> None:
    from projection_kit import Row
    from projection_kit.contracts.models import Change
    from projection_kit.recovery.index import Index

    def row(key: str, status: str, group: str = "payments") -> Row[Ticket]:
        result = edit(key, 1, status, group).row
        assert result
        return result

    rows = [row(str(i), "open") for i in range(6000)]
    frozen = Index.build(SCOPE, rows)
    changed = row("42", "done")
    updated = frozen.advance(
        [
            Change[Ticket](seq=1, key="42", before=rows[42], after=changed),
            Change[Ticket](seq=2, key="0", before=rows[0], after=row("0", "secret", "other")),
        ]
    )
    assert frozen.root == tree_from_rows(rows, False).root
    rows[42] = changed
    fresh = tree_from_rows(rows[1:], False)
    assert updated.root == fresh.root and updated.branches == fresh.branches
    assert sum(updated.buckets[k] is not v for k, v in frozen.buckets.items()) <= 2


def test_repair_cache_isolates_grants_and_bounds_retained_bytes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from projection_kit.recovery import index as repair

    other = SCOPE.model_copy(update={"topics": frozenset({"other"})})
    newer = SCOPE.model_copy(update={"policy_version": "2"})
    row = edit("1", 1, "open").row
    private = edit("2", 1, "private", "other").row
    assert row and private
    first = repair.Index.build(SCOPE, [row])
    second = repair.Index.build(other, [private])
    cache = repair.IndexCache()
    cache.install(first)
    cache.install(second)
    assert cache.get(newer) is None
    assert cache.get(SCOPE.model_copy(update={"tenant_id": "different"})) is None
    assert cache.get(SCOPE.model_copy(update={"reader": "b"})) is first
    cache.install(repair.Index.build(newer, [row]))
    assert cache.get(other) is None
    assert cache.get(SCOPE) is first
    monkeypatch.setattr(repair, "MAX_STORAGE", first.size + second.size - 1)
    cache.install(second)
    assert cache.get(newer) is None and cache.get(SCOPE) is None
    assert cache.get(other) is second


def test_repair_cache_tracks_topic_moves_and_trims_on_growth(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from projection_kit.recovery import index as repair

    other = SCOPE.model_copy(update={"topics": frozenset({"other"})})
    with closing(Journal(Ticket)) as journal:
        engine = Engine(journal)
        cache = engine._repairs
        for scope in (SCOPE, other):
            cache.install(repair.Index.build(scope, []))
        engine.apply([edit("1", 1, "open")])
        engine.apply([edit("1", 2, "moved", "other"), edit("2", 1, "open")])
        for scope in (SCOPE, other):
            view = cache.get(scope)
            assert view and view.root == tree_from_rows(engine.sync(scope).upserts, False).root
        a, b = cache.get(SCOPE), cache.get(other)
        assert a and b
        monkeypatch.setattr(repair, "MAX_STORAGE", a.size + b.size)
        engine.apply([edit("1", 3, "longer status", "other")])
        assert cache.get(SCOPE) is None
        current = cache.get(other)
        assert current and current.root == tree_from_rows(engine.sync(other).upserts, False).root


def test_equal_buckets_share_storage_until_grants_diverge(monkeypatch: pytest.MonkeyPatch) -> None:
    from projection_kit.recovery import index as repair

    broader = SCOPE.model_copy(update={"topics": frozenset({"payments", "other"})})
    with closing(Journal(Ticket)) as journal:
        engine = Engine(journal)
        cache = engine._repairs
        engine.apply([edit("1", 1, "open")])
        original = repair.Index.build(SCOPE, engine.sync(SCOPE).upserts)
        monkeypatch.setattr(repair, "MAX_STORAGE", original.size + 8)
        cache.install(original)
        cache.install(repair.Index.build(broader, engine.sync(broader).upserts))
        for revision in (1, 2):
            if revision == 2:
                engine.apply([edit("1", revision, "done")])
            wide, narrow = cache.get(broader), cache.get(SCOPE)
            assert wide and narrow
            assert next(iter(wide.buckets.values())) is next(iter(narrow.buckets.values()))
        engine.apply([edit("1", 3, "restricted", "other")])
        wide, narrow = cache.get(broader), cache.get(SCOPE)
        assert wide and narrow and wide.root != narrow.root
        assert narrow.root == tree_from_rows([], False).root
        assert wide.root == tree_from_rows(engine.sync(broader).upserts, False).root
        assert b"open" in original.payload("1")


@pytest.mark.parametrize("count", [6000, pytest.param(100000, marks=pytest.mark.benchmark)])
def test_reopened_python_repair(
    tmp_path: Path, count: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A reopened mirror rehashes only the affected prefix before and after commit."""
    import asyncio
    from collections.abc import Callable
    from time import perf_counter

    from projection_kit.contracts.models import Cursor
    from projection_kit.recovery.bootstrap import prime
    from projection_kit.recovery.stream import Session, repair

    path = str(tmp_path / "mirror.db")

    async def run(owner: Engine[Ticket]) -> None:
        with closing(Replica(Ticket, path)) as local:
            async for frame in prime(owner, SCOPE, owner.catchup(SCOPE), True):
                signed = Resume(cursor=frame.through, signature="a" * 64)
                local.apply(frame, resume=signed if not frame.chunk or frame.chunk.final else None)

        def no_scan() -> None:
            pytest.fail("unexpected server snapshot")

        elapsed: list[float] = []
        counts: list[int] = []
        session = Session({}, b"test", verify=False, typed=True)
        for i in range(20 if count == 100000 else 2):
            key = str(i)
            prefix = key_prefix(key)
            owner.apply([edit(key, 2, "closed"), edit(f"x{i}", 1, "hidden", "other")])
            with closing(Replica(Ticket, path)) as local, monkeypatch.context() as guard:
                guard.setattr(owner, "_visible", lambda scope: no_scan())
                plan = local.db.execute(
                    "EXPLAIN QUERY PLAN SELECT key,payload,leaf_v1 FROM items WHERE prefix=? LIMIT ?",
                    (prefix, 4097),
                ).fetchone()
                assert "repair_range" in plan[3]
                reads = 0

                decode = local.decode

                def counted(
                    payload: str,
                    decode: Callable[[str], Row[Ticket]] = decode,
                    prefix: str = prefix,
                ) -> Row[Ticket]:
                    nonlocal reads
                    result = decode(payload)
                    assert key_prefix(result.key) == prefix
                    reads += 1
                    return result

                guard.setattr(local, "decode", counted)
                base = local.cursor
                assert base and owner._expired(base.seq)
                receipt = Resume(
                    cursor=Cursor(binding=base.binding, seq=owner.head), signature="b" * 64
                )
                offer = None
                index = owner._repairs.get(SCOPE, True)
                assert index
                start = perf_counter()
                async for part in repair(session, "", "test", base, owner, SCOPE, receipt, index):
                    if isinstance(part, Offer):
                        offer = part
                        answer = local._answer(part)
                        assert not answer.decline and session.accept(answer)
                    else:
                        assert (
                            offer
                            and isinstance(part, Patch)
                            and [row.key for row in part.upserts] == [key]
                        )
                        local._repair(offer, part)
                elapsed.append((perf_counter() - start) * 1000)
                assert offer and reads == 2 * len(answer.leaves) and 0 < reads < count
                counts.append(reads)
                assert local.resume == receipt and local.get(key) == edit(key, 2, "closed").row
        with closing(Replica(Ticket, path)) as local:
            fresh = owner.sync(SCOPE)
            assert (
                local.cursor == fresh.through
                and replica_tree(local).root == tree_from_rows(fresh.upserts).root
            )
        print(f"{count=} reads={sorted(counts)} ms={sorted(round(t, 3) for t in elapsed)}")

    with closing(Journal(Ticket, retention=1)) as journal:
        owner = Engine(journal, capacity=1)
        for first in range(0, count, 500):
            owner.apply(edit(str(i), 1, "open") for i in range(first, first + 500))
        asyncio.run(run(owner))


def test_invalid_sqlite_branch_type_cannot_break_replica_verification() -> None:
    with closing(Journal(Ticket)) as journal, closing(Replica(Ticket)) as local:
        engine = Engine(journal)
        engine.apply([edit("1", 1, "open"), edit("2", 1, "open")])
        snapshot = engine.sync(SCOPE)
        receipt = Resume(cursor=snapshot.through, signature="a" * 64)
        local.apply(snapshot, resume=receipt)
        expected = tree_from_rows(snapshot.upserts)
        offer = Offer(
            request_id="q",
            projection="tickets",
            nonce="a" * 32,
            base=snapshot.through,
            through=snapshot.through,
            root=expected.root,
            branches=expected.branches,
        )
        with local.db:
            local.db.execute("UPDATE repair_branches SET digest=x'ff' WHERE prefix<>''")
            local.db.execute("DELETE FROM items WHERE key='2'")
        proof = local._answer(offer)
        assert proof.decline or difference(expected, proof) == (["2"], [])
        assert local.resume == receipt


def test_bootstrap_replays_multiple_edits_per_key_without_losing_the_index() -> None:
    import asyncio

    from projection_kit.recovery.bootstrap import build_index

    async def check() -> None:
        with closing(Journal(Ticket)) as journal:
            engine = Engine(journal, capacity=8)
            engine.apply([edit("a", 1, "open"), edit("b", 1, "open")])
            initial = engine.sync(SCOPE)
            engine.apply([edit("a", 2, "in progress"), edit("b", 2, "updated")])
            engine.apply([edit("a", 3, "done"), edit("b", 3, "private", "other")])
            frozen = await build_index(engine, SCOPE, initial.through.seq, initial.upserts, True)
            assert frozen and frozen.root == tree_from_rows(initial.upserts).root
            current = engine._repairs.get(SCOPE, True)
            assert current is not None
            assert current.root == tree_from_rows(engine.sync(SCOPE).upserts).root
            assert current.size == len(current.payload("a"))
            assert frozen.root != current.root

    asyncio.run(check())


def test_unsigned_snapshot_skips_unused_repair_digest() -> None:
    from unittest.mock import patch

    with Journal(Ticket) as journal, Replica(Ticket) as local:
        engine = Engine(journal)
        engine.apply([edit("row", 1, "open")])
        snapshot = engine.sync(SCOPE)
        assert snapshot.upserts
        with patch.object(local, "_guard", side_effect=AssertionError("unused repair digest")):
            local.apply(snapshot)
        assert local.cursor == snapshot.through
