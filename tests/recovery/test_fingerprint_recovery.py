import sqlite3
from collections.abc import Iterable
from contextlib import closing
from itertools import batched
from pathlib import Path

import pytest
from pydantic import BaseModel

from examples.tickets import Ticket, edit
from projection_kit import Row, Scope
from projection_kit.contracts.errors import ReplayError
from projection_kit.contracts.models import Chunk, Cursor, Frame, Resume
from projection_kit.merkle.fingerprint import fingerprint
from projection_kit.merkle.tree import key_prefix
from projection_kit.publication.engine import Engine
from projection_kit.recovery import protocol
from projection_kit.replica.sqlite import Replica
from projection_kit.storage.journal import Journal
from tests.support.merkle_reference import MerkleIndex, stored_root


@pytest.mark.integration
def test_unsupported_fingerprint_only_disables_repair() -> None:
    class Counter(BaseModel):
        count: int

    cursor = Cursor(binding="scope", seq=1)
    receipt = Resume(cursor=cursor, signature="a" * 64)
    row = Row[Counter](key="counter", topics=frozenset(), value=Counter(count=2**53))
    with Replica(Counter) as replica:
        replica.apply(Frame[Counter](start=None, through=cursor, upserts=(row,)), resume=receipt)
        assert replica.get(row.key) == row
        assert replica.resume == receipt
        assert replica.db.execute("SELECT 1 FROM repair_branches").fetchone() is None


@pytest.mark.integration
@pytest.mark.parametrize("signed", [False, True])
@pytest.mark.parametrize(("original", "changed"), [(1, "1.0"), (2**53, str(2**53 + 1))])
def test_single_frame_snapshot_checks_exact_bytes(
    signed: bool, original: int, changed: str
) -> None:
    """A shared or unavailable portable leaf must never hide a changed value."""

    class Value(BaseModel):
        amount: int | float

    before = Resume(cursor=Cursor(binding="scope", seq=1), signature="a" * 64)
    after = Resume(cursor=Cursor(binding="scope", seq=2), signature="b" * 64)
    old = Row[Value](key="old", topics=frozenset(), value=Value(amount=0))
    new = Row[Value](key="new", topics=frozenset(), value=Value(amount=original))
    snapshot = Frame[Value](start=None, through=after.cursor, upserts=(new,))
    receipt = after if signed else None
    with Replica(Value) as replica:
        replica.apply(
            Frame[Value](start=None, through=before.cursor, upserts=(old,)), resume=before
        )
        replica.db.execute(
            "CREATE TEMP TRIGGER change_amount AFTER INSERT ON items BEGIN "
            f"""UPDATE items SET payload=replace(payload,'"amount":{original}','"amount":{changed}')
            WHERE key=NEW.key; END"""
        )
        with pytest.raises(ReplayError, match="invalid local leaf"):
            replica.apply(snapshot, resume=receipt)
        assert replica.resume == before and replica.get("old") == old
        assert replica.get("new") is None
        replica.db.execute("DROP TRIGGER change_amount")
        replica.apply(snapshot, resume=receipt)
        saved = replica.get("new")
        assert saved == new and type(saved.value.amount) is int
        assert replica.progress == (receipt or after.cursor)
        assert replica.get("old") is None


@pytest.mark.integration
@pytest.mark.parametrize(
    "case",
    [
        "leaf",
        "guard",
        "short-guard",
        "long-key",
        "row-limit",
        "number",
        "prefix",
        "missing-prefix",
        "blob-key",
        "key-encoding",
        "unsupported",
    ],
)
def test_staging_checks_every_record(case: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """An unusable Merkle index must never excuse a damaged snapshot."""

    class Value(BaseModel):
        amount: int | float

    if case == "row-limit":
        monkeypatch.setattr(protocol, "MAX_ROWS", 1)

    def row(key: str, amount: int = 1) -> Row[Value]:
        return Row[Value](key=key, topics=frozenset({"t"}), value=Value(amount=amount))

    before = Resume(cursor=Cursor(binding="scope", seq=1), signature="a" * 64)
    after = Resume(cursor=Cursor(binding="scope", seq=5), signature="b" * 64)
    first = row("a" * 513 if case == "long-key" else "tail")
    victim = row("victim", 2**53 if case == "unsupported" else 1)
    # The builder consumes the first over-limit row. Damage must sort after it.
    assert key_prefix(first.key) < key_prefix("second") < key_prefix(victim.key)
    start = Frame[Value](
        start=None,
        through=after.cursor,
        upserts=(first, row("second"), victim),
        chunk=Chunk(snapshot="s", index=0, final=False),
    )
    end = Frame[Value](
        start=None,
        through=after.cursor,
        upserts=(row("last"),),
        chunk=Chunk(snapshot="s", index=1, final=True),
    )
    with Replica(Value) as replica:
        replica.apply(
            Frame[Value](start=None, through=before.cursor, upserts=(row("old"),)), resume=before
        )
        replica.db.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 10)
        replica.apply(start)
        with replica.db:
            if case == "leaf":
                replica.db.execute("UPDATE staged SET leaf_v1=zeroblob(32) WHERE key='victim'")
            elif case in ("guard", "short-guard"):
                replica.db.execute(
                    "UPDATE staged SET guard=zeroblob(?) WHERE key='victim'",
                    (64 if case == "guard" else 32,),
                )
            elif case == "key-encoding":
                replica.db.execute("UPDATE staged SET key=CAST(x'80' AS TEXT) WHERE key='victim'")
            elif case == "blob-key":
                replica.db.execute("UPDATE staged SET key=CAST(key AS BLOB) WHERE key='victim'")
            elif case in ("prefix", "missing-prefix"):
                replica.db.execute(
                    "UPDATE staged SET prefix=? WHERE key='victim'",
                    ("00" if case == "prefix" else None,),
                )
            else:
                replacement = {"number": "1.0", "unsupported": str(2**53 + 1)}.get(case, "9")
                replica.db.execute(
                    "UPDATE staged SET payload=replace(payload,?,?) WHERE key='victim'",
                    (f'"amount":{victim.value.amount}', f'"amount":{replacement}'),
                )
        with pytest.raises(ReplayError):
            replica.apply(end, resume=after)
        assert replica.resume == before and replica.get("old") == row("old")
        assert replica.get("victim") is None
        replica.apply(start)
        replica.apply(end, resume=after)
        assert replica.resume == after
        saved = replica.get("victim")
        assert saved is not None and saved == victim and type(saved.value.amount) is int
        indexed = replica.db.execute("SELECT 1 FROM repair_branches").fetchone()
        assert bool(indexed) == (case not in ("long-key", "row-limit", "unsupported"))


@pytest.mark.integration
@pytest.mark.parametrize("damage", ["changed", "missing", "lost-during-copy"])
def test_damaged_staged_snapshot_preserves_previous_receipt(damage: str) -> None:
    scope = Scope(reader="reader", policy_version="1", topics=frozenset({"payments"}))
    with Journal(Ticket) as journal, Replica(Ticket) as replica:
        engine = Engine(journal)
        engine.apply([edit("old", 1, "original")])
        first = engine.sync(scope)
        previous = Resume(cursor=first.through, signature="a" * 64)
        replica.apply(first, resume=previous)
        engine.apply([edit("old", 2, "open"), edit("new", 1, "open")])
        snapshot = engine.sync(scope)
        receipt = Resume(cursor=snapshot.through, signature="b" * 64)
        chunks = [
            snapshot.model_copy(
                update={
                    "upserts": (row,),
                    "chunk": Chunk(snapshot="transfer", index=i, final=i == 1),
                }
            )
            for i, row in enumerate(snapshot.upserts)
        ]
        replica.apply(chunks[0])
        with replica.db:
            if damage == "lost-during-copy":
                replica.db.execute(
                    "CREATE TEMP TRIGGER lose_row AFTER INSERT ON items "
                    "BEGIN DELETE FROM items WHERE key=NEW.key; END"
                )
            elif damage == "missing":
                replica.db.execute("DELETE FROM staged")
            else:
                replica.db.execute("UPDATE staged SET payload=replace(payload,'open','lost')")
        with pytest.raises(ReplayError, match=r"incomplete snapshot|invalid local leaf"):
            replica.apply(chunks[1], resume=receipt)
        assert replica.resume == previous
        assert replica.get("old") == first.upserts[0]
        assert replica.get("new") is None
        replica.db.execute("DROP TRIGGER IF EXISTS lose_row")
        replica.apply(chunks[0])
        replica.apply(chunks[1], resume=receipt)
        assert replica.resume == receipt
        assert all(replica.get(row.key) == row for row in snapshot.upserts)


@pytest.mark.integration
def test_revisions_and_restart_do_not_change_the_record_digest(tmp_path: Path) -> None:
    path = str(tmp_path / "tickets.db")
    scope = Scope(reader="reader", policy_version="1", topics=frozenset({"support"}))
    with closing(Journal(Ticket)) as journal:
        engine = Engine(journal)
        engine.apply([edit("T1", 1, "open", "support")])
        snapshot = engine.sync(scope)
        expected = fingerprint(snapshot.upserts[0])
        with closing(Replica(Ticket, path)) as replica:
            replica.apply(snapshot)
        assert engine.apply([edit("T1", 42, "open", "support")], mark=42) == 0
        assert engine.watermark == 42 and engine.head == 1
        assert fingerprint(engine.sync(scope).upserts[0]) == expected
        with closing(Replica(Ticket, path)) as reopened:
            row = reopened.get("T1")
            assert row is not None
            assert fingerprint(row) == expected
            engine.apply([edit("T1", 43, "closed", "support")])
            reopened.apply(engine.sync(scope, reopened.cursor))
            changed = reopened.get("T1")
            assert changed is not None and fingerprint(changed) != expected


@pytest.mark.integration
def test_atomic_leaf_and_checkpoint(tmp_path: Path) -> None:
    from projection_kit.contracts.errors import StorageError

    server, local = str(tmp_path / "journal.db"), str(tmp_path / "local.db")
    scope = Scope(reader="reader", policy_version="1", topics=frozenset({"payments"}))
    with closing(Journal(Ticket, server)) as j, closing(Replica(Ticket, local)) as r:
        engine = Engine(j)
        engine.apply([edit("T1", 1, "open")], mark=10)
        first = engine.sync(scope)
        old = bytes.fromhex(fingerprint(first.upserts[0]))
        receipt = Resume(cursor=first.through, signature="a" * 64)
        r.apply(first, resume=receipt)
        assert r.db.execute("SELECT leaf_v1 FROM items").fetchone() == (old,)
        j.db.execute(
            "CREATE TRIGGER fail BEFORE UPDATE ON state BEGIN SELECT RAISE(ABORT,'fail'); END"
        )
        with pytest.raises(StorageError):
            engine.apply([edit("T1", 2, "done")], mark=20)
    with closing(Journal(Ticket, server)) as j, closing(Replica(Ticket, local)) as r:
        assert (j.head, j.watermark) == (1, 10)
        assert j.db.execute("SELECT leaf_v1 FROM current").fetchone() == (old,)
        j.db.execute("DROP TRIGGER fail")
        engine = Engine(j)
        engine.apply([edit("T1", 2, "done")], mark=20)
        delta = engine.sync(scope, r.cursor)
        new = bytes.fromhex(fingerprint(delta.upserts[0]))
        assert new != old
        r.db.execute(
            "CREATE TRIGGER fail BEFORE INSERT ON progress BEGIN SELECT RAISE(ABORT,'fail'); END"
        )
        with pytest.raises(StorageError):
            r.apply(delta)
    with closing(Journal(Ticket, server)) as j, closing(Replica(Ticket, local)) as r:
        assert j.db.execute("SELECT leaf_v1 FROM current").fetchone() == (new,)
        assert r.resume == receipt and r.db.execute("SELECT leaf_v1 FROM items").fetchone() == (
            old,
        )
        r.db.execute("DROP TRIGGER fail")
        r.apply(delta)
        count = r.db.total_changes
        r.apply(delta)
        assert r.db.total_changes == count
        owner = Engine(j)
        index = MerkleIndex(owner, scope)
        index.advance(scope, owner.sync(scope))
        assert index.root == stored_root(r.db.execute("SELECT key,leaf_v1 FROM items"))
        assert r.db.execute("SELECT leaf_v1 FROM items").fetchone() == (new,)


@pytest.mark.integration
def test_missing_leaves_invalidate_root_without_losing_data(tmp_path: Path) -> None:
    path = tmp_path / "replica.db"
    row = edit("T1", 1, "open").row
    assert row
    cursor = Cursor(binding="scope", seq=1)
    with Replica(Ticket, path) as replica:
        replica.apply(Frame[Ticket](start=None, through=cursor, upserts=(row,)))
        with replica.db:
            replica.db.execute("UPDATE items SET leaf_v1=NULL")
    with Replica(Ticket, path) as r:
        assert r.get("T1") == row and r.cursor == cursor
        assert stored_root(r.db.execute("SELECT key,leaf_v1 FROM items")) is None
        assert stored_root([("T1", b"bad")]) is None


@pytest.mark.integration
@pytest.mark.benchmark
def test_sqlite_leaf_write_cost(tmp_path: Path) -> None:
    """Compare identical schemas with a null leaf and the actual SHA-256 digest."""
    from contextlib import nullcontext
    from unittest.mock import patch

    for enabled in (False, True):
        path = tmp_path / f"journal-{enabled}.db"
        with (
            closing(Journal(Ticket, str(path))) as j,
            (
                nullcontext()
                if enabled
                else patch("projection_kit.publication.batch.stored_leaf", return_value=None)
            ),
        ):
            j.db.execute("PRAGMA wal_autocheckpoint=0")
            for offset in range(0, 6000, 100):
                j.apply([edit(str(i), 1, "open") for i in range(offset, offset + 100)])
            j.db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            size = path.stat().st_size
            before = j.db.total_changes
            for i in range(100):
                j.apply([edit(str(i * 53), 2, "done")])
            writes = j.db.total_changes - before
            assert writes == 300
            wal = Path(str(path) + "-wal").stat().st_size
            print(f"{enabled=} {size=} {writes=} {wal=}")


def _install_and_exit(path: str, after_commit: bool, targeted: bool) -> None:
    """Child process deliberately exits without closing the SQLite connection."""
    import asyncio
    import os

    from projection_kit.synchronization.receipts import sign
    from tests.support.repair_reference import repair

    engine = Engine(Journal(Ticket), chunk_size=1)
    scope = Scope(reader="r", policy_version="1", topics=frozenset({"payments"}))
    replica = Replica(Ticket, path)
    engine.apply([edit("a", 1, "old")])
    snapshot = engine.sync(scope)
    secret = b"k" * 32
    replica.apply(snapshot, resume=sign(secret, snapshot.through))
    engine.apply([edit("a", 2, "new"), edit("b", 1, "new")])

    if not after_commit:
        replica.db.create_function("crash", 0, lambda: os._exit(71))
        replica.db.execute(
            "CREATE TEMP TRIGGER stop BEFORE INSERT ON progress BEGIN SELECT crash(); END"
        )

    async def grants() -> Scope:
        return scope

    async def install() -> None:
        if targeted:
            await repair(engine, replica, grants, "", secret, limit=2)
        else:
            async for frame in engine.catchup(scope):
                assert frame.chunk
                replica.apply(
                    frame, resume=sign(secret, frame.through) if frame.chunk.final else None
                )
        os._exit(72)

    asyncio.run(install())


@pytest.mark.integration
@pytest.mark.parametrize("after_commit", [False, True])
@pytest.mark.parametrize("targeted", [False, True], ids=["snapshot", "repair"])
def test_process_death_during_install(tmp_path: Path, after_commit: bool, targeted: bool) -> None:
    """Exit without Python cleanup on either side of a snapshot or repair commit."""
    import multiprocessing

    path = str(tmp_path / "replica.db")
    child = multiprocessing.get_context("spawn").Process(
        target=_install_and_exit, args=(path, after_commit, targeted)
    )
    child.start()
    try:
        child.join(timeout=10)
        assert child.exitcode == (72 if after_commit else 71)
    finally:
        if child.is_alive():
            child.kill()
            child.join()
        child.close()
    with closing(Replica(Ticket, path)) as replica:
        assert replica.resume and replica.resume.cursor.seq == (3 if after_commit else 1)
        from projection_kit.synchronization.receipts import sign

        assert replica.resume == sign(b"k" * 32, replica.resume.cursor)
        assert (replica.get("b") is not None) == after_commit
        for key, leaf in replica.db.execute("SELECT key,leaf_v1 FROM items"):
            row = replica.get(key)
            assert row and row.value.status == ("new" if after_commit else "old")
            assert leaf == bytes.fromhex(fingerprint(row))


@pytest.mark.integration
@pytest.mark.parametrize(
    ("count", "chunk_size"),
    [(0, None), (2048, None), (2048, 500), pytest.param(100_000, 500, marks=pytest.mark.benchmark)],
)
def test_signed_seed_builds_one_bucket_at_a_time(
    count: int, chunk_size: int | None, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the full reference root and every branch without a full-size working tree."""
    from projection_kit.merkle.tree import Node, tree
    from tests.support.merkle_reference import replica_tree

    cursor = Cursor(binding="scope", seq=count)
    receipt = Resume(cursor=cursor, signature="a" * 64)
    rows = (
        Row[Ticket](key=str(i), topics=frozenset({"t"}), value=Ticket(status="open"))
        for i in range(cursor.seq)
    )
    sizes: list[int] = []

    def measured(records: Iterable[tuple[str, bytes | None]]) -> Node | None:
        result = tree(records)
        assert result is not None
        sizes.append(result.size)
        return result

    with Replica(Ticket, tmp_path / "seed.db") as replica:
        with monkeypatch.context() as guard:
            guard.setattr(protocol, "tree", measured)
            pages = batched(rows, chunk_size) if chunk_size else (tuple(rows),)
            for index, page in enumerate(pages):
                final = chunk_size is None or (index + 1) * chunk_size >= count
                chunk = Chunk(snapshot="s", index=index, final=final) if chunk_size else None
                replica.apply(
                    Frame[Ticket](start=None, through=cursor, upserts=page, chunk=chunk),
                    resume=receipt if final else None,
                )
        print(f"rows={count} buckets={len(sizes)} largest={max(sizes, default=0)}")
        expected = replica_tree(replica)
        assert dict(replica.db.execute("SELECT prefix,digest FROM repair_branches")) == {
            **expected.branches,
            "": expected.root,
        }
        assert sum(sizes) == count and len(sizes) == len(expected.branches)
        counts = replica.db.execute("SELECT count(*) FROM items GROUP BY prefix ORDER BY prefix")
        assert sizes == [count for (count,) in counts]
        assert replica.resume == receipt


@pytest.mark.integration
def test_summary_limit_applies_across_buckets(monkeypatch: pytest.MonkeyPatch) -> None:
    """Overflow in a later bucket disables indexing without rejecting valid rows."""
    assert key_prefix("a") != key_prefix("b")
    monkeypatch.setattr(protocol, "MAX_ROWS", 1)
    cursor = Cursor(binding="scope", seq=2)
    receipt = Resume(cursor=cursor, signature="a" * 64)
    with Replica(Ticket) as replica:
        items = tuple(
            Row[Ticket](key=k, topics=frozenset(), value=Ticket(status="open")) for k in ("a", "b")
        )
        replica.apply(Frame[Ticket](start=None, through=cursor, upserts=items), resume=receipt)
        assert replica.resume == receipt
        assert replica.db.execute("SELECT count(*) FROM items").fetchone() == (2,)
        assert replica.db.execute("SELECT 1 FROM repair_branches").fetchone() is None


@pytest.mark.integration
def test_skewed_bucket_falls_back_without_losing_valid_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(protocol, "MAX_BATCH_ROWS", 1)
    keys = ("a", next(str(i) for i in range(10000) if key_prefix(str(i)) == key_prefix("a")))
    cursor = Cursor(binding="scope", seq=2)
    receipt = Resume(cursor=cursor, signature="a" * 64)
    with Replica(Ticket) as replica:
        items = tuple(
            Row[Ticket](key=k, topics=frozenset(), value=Ticket(status="open")) for k in keys
        )
        replica.apply(Frame[Ticket](start=None, through=cursor, upserts=items), resume=receipt)
        assert replica.resume == receipt
        assert all(replica.get(r.key) == r for r in items)
        assert replica.db.execute("SELECT 1 FROM repair_branches").fetchone() is None
