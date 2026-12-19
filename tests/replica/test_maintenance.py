"""Recovery decisions and bounded maintenance on a signed SQLite workspace."""

import asyncio
from contextlib import closing
from pathlib import Path

import pytest
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from pydantic import BaseModel, field_serializer

from examples.tickets import Ticket, edit
from projection_kit import Row
from projection_kit.contracts.errors import ReplayError, StorageError
from projection_kit.contracts.models import Chunk, Resume
from projection_kit.merkle.fingerprint import fingerprint
from projection_kit.merkle.tree import key_prefix
from projection_kit.observability.signals import Telemetry
from projection_kit.publication.engine import Engine
from projection_kit.recovery.checkpoint import checkpoint, restore
from projection_kit.recovery.index import Index
from projection_kit.recovery.protocol import Offer, Patch, repair_digest
from projection_kit.recovery.stream import Session, repair
from projection_kit.replica import index as replica_index
from projection_kit.replica.group import ReplicaGroup, destination
from projection_kit.replica.sqlite import Replica
from projection_kit.storage.journal import Journal
from tests.support.merkle_reference import SCOPE, replica_tree

pytestmark = pytest.mark.integration


def test_small_snapshot_reason() -> None:
    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])
    try:
        with Telemetry(meter_provider=provider).activate(), closing(Journal(Ticket)) as journal:
            engine = Engine(journal)
            engine.apply([edit("private-id", 1, "open")])
            snap = engine.sync(SCOPE)
            receipt = Resume(cursor=snap.through, signature="a" * 64)

            async def check() -> None:
                stream = repair(
                    Session.create({}, "secret", False),
                    "test",
                    "rid",
                    snap.through,
                    engine,
                    SCOPE,
                    receipt,
                    Index.build(SCOPE, snap.upserts),
                )
                assert [x async for x in stream] == []

            asyncio.run(check())
            data = reader.get_metrics_data()
            assert data and "offer_cost" in str(data) and "private-id" not in str(data)
    finally:
        provider.shutdown()


def test_delta_updates_in_place_without_clearing_idle_staging() -> None:
    with Journal(Ticket) as journal, Replica(Ticket) as local:
        engine = Engine(journal)
        engine.apply([edit("one", 1, "open"), edit("two", 1, "open")])
        local.apply(engine.sync(SCOPE))
        before = dict(local.db.execute("SELECT key,rowid FROM items"))

        engine.apply([edit("one", 2, "done")])
        statements: list[str] = []
        local.db.set_trace_callback(statements.append)
        local.apply(engine.sync(SCOPE, local.cursor))
        local.db.set_trace_callback(None)
        assert not any(
            s.startswith(("DELETE FROM transfer", "DELETE FROM staged")) for s in statements
        )
        assert dict(local.db.execute("SELECT key,rowid FROM items")) == before
        assert local.get("one") == edit("one", 2, "done").row
        assert list(local.db.execute("SELECT prefix FROM repair_dirty")) == [(key_prefix("one"),)]


def test_only_a_committed_delta_discards_an_interrupted_snapshot() -> None:
    with Journal(Ticket) as journal, Replica(Ticket) as local:
        engine = Engine(journal)
        engine.apply([edit("one", 1, "open")])
        local.apply(engine.sync(SCOPE))
        engine.apply([edit("one", 2, "done")])
        delta = engine.sync(SCOPE, local.cursor)
        pending = Chunk(snapshot="s", index=0, final=False)
        local.apply(engine.sync(SCOPE).model_copy(update={"chunk": pending}))
        local.db.execute(
            "CREATE TEMP TRIGGER fail BEFORE INSERT ON progress BEGIN SELECT RAISE(ABORT,'fail'); END"
        )
        with pytest.raises(StorageError):
            local.apply(delta)
        assert local.db.execute("SELECT key FROM staged").fetchone() == ("one",)
        assert local.get("one") == edit("one", 1, "open").row
        local.db.execute("DROP TRIGGER fail")
        local.apply(delta)
        assert local.db.execute("SELECT 1 FROM transfer").fetchone() is None
        assert local.db.execute("SELECT 1 FROM staged").fetchone() is None
        assert local.get("one") == edit("one", 2, "done").row


def test_applied_changes_do_not_consume_proof_budget() -> None:
    with closing(Journal(Ticket)) as journal, closing(Replica(Ticket)) as local:
        engine = Engine(journal)
        engine.apply([edit(str(i), 1, "open") for i in range(4500)])
        snapshot = engine.sync(SCOPE)
        receipt = Resume(cursor=snapshot.through, signature="a" * 64)
        local.apply(snapshot, resume=receipt)
        with local.db:
            local.db.execute("UPDATE items SET payload=payload")
        engine.apply([edit("1", 2, "closed")])
        current = engine.sync(SCOPE)
        index = Index.build(SCOPE, current.upserts, typed=True)
        offer = Offer(
            request_id="q",
            projection="test",
            nonce="a" * 32,
            base=receipt.cursor,
            through=current.through,
            root=index.root,
            branches=index.branches,
        )
        answer = local._answer(offer)
        assert not answer.decline and set(answer.prefixes) == {key_prefix("1")}
        assert local.resume == receipt and local.db.execute(
            "SELECT count(*) FROM repair_dirty"
        ).fetchone() == (0,)
        assert local._answer(offer) == answer


def test_refresh_rollback_and_later_update() -> None:
    with closing(Journal(Ticket)) as journal, closing(Replica(Ticket)) as local:
        engine = Engine(journal)
        engine.apply([edit(str(i), 1, "open") for i in range(100)])
        snap = engine.sync(SCOPE)
        local.apply(snap, resume=Resume(cursor=snap.through, signature="a" * 64))
        db = local.db
        with db:
            db.execute("UPDATE items SET payload=payload")
        count = db.execute("SELECT count(*) FROM repair_dirty").fetchone()
        with pytest.raises(ValueError):
            replica_index.refresh(db, lambda p, n: [("bad", "invalid")])
        assert db.execute("SELECT count(*) FROM repair_dirty").fetchone() == count
        replica_index.refresh(db, local._leaves)
        with db:
            db.execute("DELETE FROM items WHERE key='1'")
        assert list(db.execute("SELECT prefix FROM repair_dirty")) == [(key_prefix("1"),)]


def test_local_read_limit_is_independent_of_proof_size(monkeypatch: pytest.MonkeyPatch) -> None:
    with closing(Journal(Ticket)) as journal, closing(Replica(Ticket)) as local:
        engine = Engine(journal)
        engine.apply([edit("T002", 1, "open"), edit("T128", 1, "open")])
        snap = engine.sync(SCOPE)
        receipt = Resume(cursor=snap.through, signature="a" * 64)
        local.apply(snap, resume=receipt)
        remote = Index.build(SCOPE, (), True)
        offer = Offer(
            request_id="q",
            projection="test",
            nonce="a" * 32,
            base=receipt.cursor,
            through=receipt.cursor,
            root=remote.root,
            branches={},
        )
        assert len(local._answer(offer).leaves) == 2
        monkeypatch.setattr(replica_index, "MAX_LOCAL_ROWS", 1)
        assert local._answer(offer).decline


def test_missing_prefix_declines_repair_until_snapshot_replacement() -> None:
    with Journal(Ticket) as journal, Replica(Ticket) as local:
        journal.apply([edit("one", 1, "open")])
        frame = Engine(journal).sync(SCOPE)
        receipt = Resume(cursor=frame.through, signature="a" * 64)
        local.apply(frame, resume=receipt)
        index = Index.build(SCOPE, frame.upserts, typed=True)
        offer = Offer(
            request_id="q",
            projection="test",
            nonce="a" * 32,
            base=receipt.cursor,
            through=receipt.cursor,
            root=index.root,
            branches=index.branches,
        )
        with local.db:
            local.db.execute("UPDATE items SET prefix=NULL")
        with pytest.raises(ReplayError, match="invalid repair prefix"):
            list(local._leaves())
        assert local._answer(offer).decline
        assert local.resume == receipt
        local.apply(frame, resume=receipt)
        assert not local._answer(offer).decline


def test_typed_repair_uses_one_json_projection() -> None:
    class Counted(BaseModel):
        value: int

        @field_serializer("value")
        def serialize(self, v: int) -> int:
            calls.append(v)
            return v

    calls: list[int] = []
    row = Row[Counted](key="k", topics=SCOPE.topics, value=Counted(value=2))
    calls.clear()
    result = repair_digest(row, True)
    assert calls == [2]
    assert result == repair_digest(row, True, fingerprint(row))
    for typed in (True, False):
        expected = row.model_dump_json(round_trip=True).encode()
        calls.clear()
        index = Index.build(SCOPE, [row], typed)
        assert calls == [2]
        assert index.payload("k") == expected
        assert index.buckets[key_prefix("k")]["k"][0] == repair_digest(row, typed)


def test_adaptive_round_trip(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("projection_kit.recovery.protocol.REFINE_AT", 2)

    async def check() -> None:
        with closing(Journal(Ticket)) as journal, closing(Replica(Ticket)) as local:
            engine = Engine(journal)
            engine.apply(
                [
                    edit("T002", 1, "open"),
                    edit("T128", 1, "open"),
                    edit("large", 1, "stable" * 2048),
                ]
            )
            snap = engine.sync(SCOPE)
            local.apply(snap, resume=Resume(cursor=snap.through, signature="a" * 64))
            engine.apply([edit("T128", 2, "closed")])
            current = engine.sync(SCOPE)
            receipt = Resume(cursor=current.through, signature="b" * 64)
            session = Session.create({}, "peer", False)
            session.refine = True
            index = Index.build(SCOPE, current.upserts, typed=True)
            stream = repair(session, "test", "rid", snap.through, engine, SCOPE, receipt, index)
            first = await anext(stream)
            assert isinstance(first, Offer)
            group = ReplicaGroup(destination("test", Ticket(status="open"), local))
            group.request("rid")
            request = group._answer(first.model_dump_json())
            assert request.kind == "refine-v1" and not request.leaves and session.accept(request)
            second = await anext(stream)
            assert (
                isinstance(second, Offer)
                and second.nonce != first.nonce
                and not session.accept(request)
            )
            with pytest.raises(ReplayError):
                group._answer(second.model_copy(update={"root": "0" * 64}).model_dump_json())
            answer = group._answer(second.model_dump_json())
            assert set(answer.leaves) == {"T128"} and session.accept(answer)
            patch = await anext(stream)
            assert isinstance(patch, Patch)
            assert group._patch(patch.model_dump_json()) is None
            assert local.resume == receipt and replica_tree(local, strict=False).root == index.root
            await stream.aclose()
            assert not session.pending

    asyncio.run(check())


def test_checkpoint_estimate_skips_expensive_reads(monkeypatch: pytest.MonkeyPatch) -> None:
    async def check() -> None:
        with closing(Journal(Ticket)) as journal:
            engine = Engine(journal)
            engine.apply([edit("T002", 1, "open"), edit("T128", 1, "open")])
            snap = engine.sync(SCOPE)
            index = Index.build(SCOPE, snap.upserts, True)
            await checkpoint(engine, index, engine.head)
            saved = await restore(engine, SCOPE, True)
            assert saved
            monkeypatch.setattr("projection_kit.recovery.checkpoint.MAX_SOURCE_ROWS", 1)

            def unexpected(*args: object) -> None:
                pytest.fail("unnecessary source read")

            monkeypatch.setattr(engine._branches, "read", unexpected)
            assert await saved.select((key_prefix("T002"),)) is None

    asyncio.run(check())


def test_signed_deltas_audit_clean_buckets_without_idle_time() -> None:
    with closing(Journal(Ticket)) as journal, closing(Replica(Ticket)) as local:
        engine = Engine(journal)
        engine.apply([edit("1", 1, "open")])
        snap = engine.sync(SCOPE)
        local.apply(snap, resume=Resume(cursor=snap.through, signature="a" * 64))
        with local.db:
            local.db.execute("UPDATE repair_branches SET digest='broken' WHERE prefix<>''")
        engine.apply([edit("2", 1, "new")])
        delta = engine.sync(SCOPE, snap.through)
        receipt = Resume(cursor=delta.through, signature="b" * 64)
        local.apply(delta, resume=receipt)
        dirty = {prefix for (prefix,) in local.db.execute("SELECT prefix FROM repair_dirty")}
        assert dirty == {key_prefix("1"), key_prefix("2")}
        assert local.resume == receipt


def test_audit_failure_preserves_committed_delta(monkeypatch: pytest.MonkeyPatch) -> None:
    def fail(*args: object) -> None:
        raise RuntimeError("optional audit failed")

    with Journal(Ticket) as journal, Replica(Ticket) as local:
        engine = Engine(journal)
        engine.apply([edit("T002", 1, "open")])
        snap = engine.sync(SCOPE)
        local.apply(snap, resume=Resume(cursor=snap.through, signature="a" * 64))
        monkeypatch.setattr(replica_index, "audit", fail)
        engine.apply([edit("T003", 1, "open")])
        delta = engine.sync(SCOPE, snap.through)
        receipt = Resume(cursor=delta.through, signature="b" * 64)
        local.apply(delta, resume=receipt)
        assert local.resume == receipt and local.get("T003") == delta.upserts[0]


@pytest.mark.parametrize("fault", ["prefix", "payload", "key"])
def test_damaged_row_does_not_block_audit_rotation(
    monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    with closing(Journal(Ticket)) as journal, closing(Replica(Ticket)) as local:
        engine = Engine(journal)
        engine.apply([edit(key, 1, "open") for key in ("T002", "T003")])
        snap = engine.sync(SCOPE)
        receipt = Resume(cursor=snap.through, signature="a" * 64)
        local.apply(snap, resume=receipt)
        idle = engine.sync(SCOPE, receipt.cursor)
        first, second = sorted((key_prefix("T002"), key_prefix("T003")))
        with local.db:
            # Simulate a silent storage fault without a corresponding dirty marker.
            if fault == "prefix":
                local.db.execute("UPDATE items SET prefix=? WHERE prefix=?", (first, second))
            else:
                if fault == "payload":
                    local.db.execute(
                        "UPDATE items SET payload=CAST(x'80' AS TEXT) WHERE prefix=?", (first,)
                    )
                else:
                    local.db.execute(
                        "UPDATE items SET key=CAST(key AS BLOB) WHERE prefix=?", (first,)
                    )
                local.db.execute("UPDATE items SET payload='bad' WHERE prefix=?", (second,))
            local.db.execute("DELETE FROM repair_dirty")
        if fault == "key":
            engine.apply([edit("T004", 2, "open")])
            delta = engine.sync(SCOPE, receipt.cursor)
            receipt = Resume(cursor=delta.through, signature="b" * 64)
            local.apply(delta, resume=receipt)
            assert local.resume == receipt
            idle = engine.sync(SCOPE, receipt.cursor)
        for prefix in (first, second):
            monkeypatch.setattr(local, "_next_check", 0.0)
            local.apply(idle, resume=receipt)
            assert local.db.execute(
                "SELECT 1 FROM repair_dirty WHERE prefix=?", (prefix,)
            ).fetchone()
            assert local.resume == receipt


def test_idle_maintenance_and_silent_damage(monkeypatch: pytest.MonkeyPatch) -> None:
    with closing(Journal(Ticket)) as journal, closing(Replica(Ticket)) as local:
        engine = Engine(journal)
        engine.apply([edit(str(i), 1, "open") for i in range(100)])
        snap = engine.sync(SCOPE)
        receipt = Resume(cursor=snap.through, signature="a" * 64)
        local.apply(snap, resume=receipt)
        idle = engine.sync(SCOPE, receipt.cursor)
        with local.db:
            local.db.execute("UPDATE items SET payload=payload")
        count = local.db.execute("SELECT count(*) FROM repair_dirty").fetchone()[0]
        local.apply(idle, resume=receipt)
        assert local.db.execute("SELECT count(*) FROM repair_dirty").fetchone()[0] == count
        replica_index.refresh(local.db, local._leaves)
        with local.db:
            local.db.execute("UPDATE items SET payload='broken' WHERE key='1'")
            local.db.execute("DELETE FROM repair_dirty")
        for _ in range(count):
            monkeypatch.setattr(local, "_next_check", 0.0)
            local.apply(idle, resume=receipt)
            if local.db.execute("SELECT 1 FROM repair_dirty").fetchone():
                break
        assert local.db.execute("SELECT prefix FROM repair_dirty").fetchone() == (key_prefix("1"),)
        assert local.resume == receipt


@pytest.mark.benchmark
@pytest.mark.parametrize("count", [6000, 100000])
def test_frozen_bucket_cost(count: int) -> None:
    """Measure the frozen repair view separately from tree-only updates."""
    import tracemalloc
    from statistics import median
    from time import perf_counter_ns

    def row(i: int, status: str) -> Row[Ticket]:
        item = edit(str(i), 1, status).row
        assert item
        return item

    frozen = Index.build(SCOPE, (row(i, "open") for i in range(count)), True)
    for status in ("open", "closed"):
        timings = []
        copies = []
        retained = []
        for i in range(100):
            item = row(i, status)
            changes = [(item.key, item)]
            start = perf_counter_ns()
            updated = frozen._apply(changes)
            timings.append((perf_counter_ns() - start) / 1000)
            touched = [b for p, b in updated.buckets.items() if b is not frozen.buckets[p]]
            copies.append(sum(map(len, touched)))
            assert (updated.root == frozen.root) == (status == "open")
            assert len(touched) <= 1
            if i < 10:
                tracemalloc.start()
                measured = frozen._apply(changes)
                retained.append(tracemalloc.get_traced_memory()[0])
                tracemalloc.stop()
                assert measured.root == updated.root
        print(count, status, median(timings), median(copies), median(retained))


def test_unchanged_batch_reuses_frozen_index() -> None:
    item = edit("T002", 1, "open").row
    sibling = edit("T128", 1, "open").row
    assert item and sibling
    frozen = Index.build(SCOPE, [item, sibling], True)
    assert frozen._apply([(item.key, item), ("missing", None)]) is frozen
    changed = frozen._apply([(item.key, None), (sibling.key, None)])
    assert changed.size == 0 and changed.node is None
    assert frozen.payload(item.key) and frozen.payload(sibling.key)


@pytest.mark.parametrize(
    "damage",
    [
        "ALTER TABLE items DROP COLUMN leaf_v1",
        "DROP TRIGGER repair_add; DROP TRIGGER repair_drop; DROP TRIGGER repair_edit; "
        "DROP INDEX repair_range; ALTER TABLE items DROP COLUMN prefix",
        "DROP TABLE items",
    ],
)
def test_unsupported_replica_preserves_saved_receipt(tmp_path: Path, damage: str) -> None:
    import sqlite3

    path = tmp_path / "replica.db"
    with Journal(Ticket) as journal, Replica(Ticket, path) as replica:
        journal.apply([edit("a", 1, "open")])
        frame = Engine(journal).sync(SCOPE)
        receipt = Resume(cursor=frame.through, signature="a" * 64)
        replica.apply(frame, resume=receipt)
        replica.db.executescript(damage)
        before = list(replica.db.iterdump())
    with pytest.raises(StorageError, match="Unsupported SQLite schema for items"):
        Replica(Ticket, path)
    with closing(sqlite3.connect(path)) as db:
        assert list(db.iterdump()) == before
        assert db.execute("SELECT token FROM progress").fetchone() == (receipt.model_dump_json(),)
