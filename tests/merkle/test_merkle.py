"""Compare the incremental index to the complete authorized collection."""

import random
from collections.abc import Iterator
from contextlib import closing
from hashlib import sha256
from unittest.mock import patch

import pytest

from examples.tickets import Ticket, edit
from projection_kit import Observation, Row, Scope
from projection_kit.contracts.models import Chunk
from projection_kit.merkle.fingerprint import fingerprint
from projection_kit.publication.engine import Engine
from projection_kit.storage.journal import Journal
from tests.support.merkle_reference import MerkleIndex

pytestmark = pytest.mark.unit
VIEW = Scope(reader="one", topics=frozenset({"a", "b"}), policy_version="1", tenant_id="t")


@pytest.fixture
def engine() -> Iterator[Engine[Ticket]]:
    with closing(Journal(Ticket, retention=100_000)) as journal:
        yield Engine(journal)


def reference(rows: tuple[Row[Ticket], ...]) -> bytes:
    """Scan bit prefixes from the root without using production placement or batching."""

    def fold(items: dict[str, bytes]) -> bytes:
        if len(items) == 1:
            return next(iter(items.values()))
        for depth in range(256):
            left = {k: v for k, v in items.items() if k[depth] == "0"}
            if left and len(left) < len(items):
                right = {k: v for k, v in items.items() if k[depth] == "1"}
                return sha256(
                    b"projection-kit/branch/v1\0" + bytes([255 - depth]) + fold(left) + fold(right)
                ).digest()
        raise AssertionError("non-distinct paths")

    if not rows:
        return sha256(b"projection-kit/empty/v1").digest()
    return fold(
        {
            f"{int(sha256(row.key.encode()).hexdigest(), 16):0256b}": bytes.fromhex(
                fingerprint(row)
            )
            for row in rows
        }
    )


def test_random_batches(engine: Engine[Ticket]) -> None:
    rng = random.Random(80)
    frame = engine.sync(VIEW)
    index = MerkleIndex(engine, VIEW)
    index.advance(VIEW, frame)
    for revision in range(1, 101):
        batch: list[Observation[Ticket]] = []
        for key in rng.sample(range(90), rng.randrange(1, 15)):
            if rng.randrange(5) == 0:
                batch.append(Observation[Ticket](key=str(key), revision=revision, row=None))
            else:
                batch.append(edit(str(key), revision, str(revision), rng.choice("abc")))
        engine.apply(batch)
        frame = engine.sync(VIEW, frame.through)
        assert frame.start is not None
        index.advance(VIEW, frame)
        fresh = engine.sync(VIEW)
        assert index.root == reference(fresh.upserts)
        assert index.size == len(fresh.upserts)


def test_authorized_union_and_isolation(engine: Engine[Ticket]) -> None:
    index = MerkleIndex(engine, VIEW)
    empty = index.root
    engine.apply([edit("b", 1, "open", "a"), edit("hidden", 1, "secret", "c")])
    frame = engine.sync(VIEW)
    index.advance(VIEW, frame)
    assert index.size == 1
    first = index.root
    peer = VIEW.model_copy(update={"reader": "two"})
    peer_cursor = engine.sync(peer).through
    engine.apply([edit("hidden", 2, "closed", "c")])
    hidden = engine.sync(peer, peer_cursor)
    assert index.advance(peer, hidden).writes == 0
    assert first == index.root
    for changes in ({"tenant_id": "u"}, {"policy_version": "2"}, {"topics": frozenset({"c"})}):
        other = VIEW.model_copy(update=changes)
        with pytest.raises(ValueError):
            index.advance(other, engine.sync(other))
    with pytest.raises(ValueError):
        index.advance(VIEW, hidden)
    assert index.root == first
    engine.apply([edit("b", 2, "open", "c")])  # Still visible via its key topic.
    moved = engine.sync(peer, hidden.through)
    index.advance(peer, moved)
    assert index.size == 1 and index.root != first
    engine.apply([Observation[Ticket](key="b", revision=3, row=None)])
    deleted = engine.sync(peer, moved.through)
    index.advance(peer, deleted)
    assert index.root == empty and index.size == 0
    with pytest.raises(ValueError):
        index.advance(peer, moved)


def test_failed_batch_keeps_previous_tree_and_checkpoint(engine: Engine[Ticket]) -> None:
    index = MerkleIndex(engine, VIEW)
    initial = engine.sync(VIEW)
    index.advance(VIEW, initial)
    empty = index.root
    engine.apply([edit("x", 1, "open", "a"), edit("y", 1, "open", "b")])
    delta = engine.sync(VIEW, initial.through)
    with (
        patch("tests.support.merkle_reference.key_path", return_value=0),
        pytest.raises(ValueError, match="collision"),
    ):
        index.advance(VIEW, delta)
    partial = engine.sync(VIEW).model_copy(
        update={"chunk": Chunk(snapshot="s", index=0, final=False)}
    )
    with pytest.raises(ValueError):
        index.advance(VIEW, partial)
    assert index.root == empty
    assert index.advance(VIEW, delta).writes == 3
    engine.apply([edit("x", 2, "done", "a"), edit("y", 2, "done", "b")])
    both = engine.sync(VIEW, delta.through)
    assert index.advance(VIEW, both).writes == 3
    assert index.root == reference(both.upserts)


@pytest.mark.benchmark
@pytest.mark.parametrize("count", [6000, 100000])
def test_index_cost(engine: Engine[Ticket], count: int) -> None:
    """Measure only index work. Frames and source writes are outside the timer."""
    import tracemalloc
    from time import perf_counter

    for offset in range(0, count, 500):
        engine.apply([edit(str(i), 1, "open", "a") for i in range(offset, offset + 500)])
    snapshot = engine.sync(VIEW)
    tracemalloc.start()
    try:
        index = MerkleIndex(engine, VIEW)
        initial = index.advance(VIEW, snapshot)
        retained, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert initial.writes == 2 * count - 1
    cursor = snapshot.through
    del snapshot
    timings: list[float] = []
    visits: list[int] = []
    allocations: list[int] = []
    for key in random.Random(80).sample(range(count), 100):
        engine.apply([edit(str(key), 2, "fixed", "a")])
        delta = engine.sync(VIEW, cursor)
        assert delta.start == cursor.seq and len(delta.upserts) == 1
        start = perf_counter()
        changed = index.advance(VIEW, delta)
        timings.append((perf_counter() - start) * 1000)
        visits.append(changed.reads)
        allocations.append(changed.writes)
        assert 1 <= changed.writes <= 257
        cursor = delta.through
    timings.sort()
    print(
        f"{count=} {initial=} {retained=} {peak=} "
        f"edit_ms_p50_p95_p99={timings[49], timings[94], timings[98]} "
        f"visits={min(visits), max(visits)} allocations={min(allocations), max(allocations)}"
    )
    for batch in (0, count // 100, count):
        for offset in range(0, batch, 500):
            engine.apply(
                [
                    edit(str(i), 3 + batch, str(batch), "a")
                    for i in range(offset, min(offset + 500, batch))
                ]
            )
        delta = engine.sync(VIEW, cursor)
        assert delta.start == cursor.seq and len(delta.upserts) == batch
        start = perf_counter()
        work = index.advance(VIEW, delta)
        elapsed = perf_counter() - start
        cursor = delta.through
        del delta
        fresh = engine.sync(VIEW)
        rebuilt = MerkleIndex(engine, VIEW)
        start = perf_counter()
        rebuilt.advance(VIEW, fresh)
        full = perf_counter() - start
        assert index.root == rebuilt.root and index.size == count
        assert work.writes <= min(batch * 257, initial.writes)
        print(f"{batch=} {work=} edit_ms={elapsed * 1000:.3f} rebuild_ms={full * 1000:.3f}")
        del rebuilt, fresh


def test_invalid_frames_cannot_replace_a_valid_root(engine: Engine[Ticket]) -> None:
    engine.apply([edit("one", 1, "open", "a")])
    initial = engine.sync(VIEW)
    index = MerkleIndex(engine, VIEW)
    index.advance(VIEW, initial)
    original = index.root
    engine.apply([edit("one", 2, "closed", "c")])
    other = VIEW.model_copy(update={"topics": frozenset({"c"})})
    hidden = engine.sync(other)
    current = engine.sync(VIEW)
    assert not current.upserts
    with pytest.raises(ValueError, match="outside index scope"):
        index.advance(VIEW, current.model_copy(update={"upserts": hidden.upserts}))
    engine.apply([edit("two", 1, "open", "a")])
    gap = engine.sync(VIEW, current.through)
    with pytest.raises(ValueError, match="contiguous"):
        index.advance(VIEW, gap)
    assert index.root == original and index.size == 1
    index.advance(VIEW, current)
    assert index.root == reference(()) and index.size == 0
    index.advance(VIEW, gap)
    assert index.root == reference(engine.sync(VIEW).upserts)


def test_repeated_key_edits_only_hash_the_final_row(engine: Engine[Ticket]) -> None:
    engine.apply([edit("one", 1, "open", "a"), edit("two", 1, "open", "b")])
    frame = engine.sync(VIEW)
    index = MerkleIndex(engine, VIEW)
    index.advance(VIEW, frame)
    original = index.root
    engine.apply([edit("one", 2, "closed", "a")])
    engine.apply([edit("one", 3, "open", "a")])
    delta = engine.sync(VIEW, frame.through)
    with patch("tests.support.merkle_reference.fingerprint", wraps=fingerprint) as digest:
        work = index.advance(VIEW, delta)
        digest.assert_called_once_with(delta.upserts[0])
    assert work.writes == 0 and index.root == original


def test_differences_across_compressed_paths() -> None:
    from projection_kit.merkle.tree import tree
    from tests.support.merkle_reference import differences

    rng = random.Random(23)
    before: dict[str, bytes] = {}
    for _ in range(100):
        after = before.copy()
        for i in rng.sample(range(120), 30):
            if rng.randrange(3):
                after[str(i)] = rng.randbytes(32)
            else:
                after.pop(str(i), None)
        expected = {k for k in before.keys() | after.keys() if before.get(k) != after.get(k)}
        left, right = tree(before.items()), tree(after.items())
        assert sorted(differences(left, right)) == sorted(expected)
        assert sorted(differences(right, left)) == sorted(expected)
        before = after
