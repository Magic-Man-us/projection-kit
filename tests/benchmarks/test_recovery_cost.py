"""Experiment only. Compare repair with scoped replacement after journal expiry."""

import hashlib
import json
from collections.abc import Iterable
from contextlib import closing
from statistics import median
from time import perf_counter

import pytest
from pydantic import BaseModel

from examples.tickets import Ticket, edit
from projection_kit import Observation, Row, Scope
from projection_kit.contracts.models import Cursor, Frame
from projection_kit.publication.engine import Engine
from projection_kit.replica.sqlite import Replica
from projection_kit.storage.journal import Journal

pytestmark = pytest.mark.integration
_SCOPE = Scope(reader="a", tenant_id="demo", topics=frozenset({"payments"}), policy_version="1")


def test_repair_matches_replacement_after_moves_and_deletion() -> None:
    with closing(Journal(Ticket, retention=1)) as journal, closing(Replica(Ticket)) as local:
        engine = Engine(journal, capacity=1)
        engine.apply(
            [edit("old", 1, "open"), edit("gone", 1, "open"), edit("new", 1, "open", "other")]
        )
        local.apply(engine.sync(_SCOPE))
        engine.apply(
            [
                edit("old", 2, "open", "other"),
                Observation[Ticket](key="gone", revision=2, row=None),
                edit("new", 2, "open"),
                edit("secret", 2, "private", "other"),
            ]
        )
        expected = engine.sync(_SCOPE, local.cursor)
        assert expected.start is None
        assert [row.key for row in expected.upserts] == ["new"]
        _recover(engine, local, repair=True)
        _verify(local, expected)


def test_changed_scope_rejects_repair_before_reading_local_rows() -> None:
    with closing(Journal(Ticket)) as journal, closing(Replica(Ticket)) as local:
        engine = Engine(journal)
        local.apply(engine.sync(_SCOPE.model_copy(update={"policy_version": "old"})))
        with pytest.raises(ValueError, match="scope"):
            _recover(engine, local, repair=True)


class _Request(BaseModel):
    cursor: Cursor
    hashes: dict[int, str] | None = None


class _Repair(BaseModel):
    through: Cursor
    buckets: set[int]
    rows: tuple[Row[Ticket], ...]


def _bucket(key: str) -> int:
    return hashlib.sha256(key.encode()).digest()[0]


def _hashes(rows: Iterable[Row[Ticket]]) -> dict[int, str]:
    # The ticket fixture has one scalar field. Normalize its unordered topic set.
    buckets = [hashlib.sha256() for _ in range(256)]
    for row in sorted(rows, key=lambda r: r.key):
        record = json.dumps([row.key, sorted(row.topics), row.value.status])
        buckets[_bucket(row.key)].update(record.encode())
    return {i: h.hexdigest() for i, h in enumerate(buckets)}


def _read(local: Replica[Ticket]) -> dict[str, Row[Ticket]]:
    return {
        key: local.decode(data) for key, data in local.db.execute("SELECT key,payload FROM items")
    }


def _recover(engine: Engine[Ticket], local: Replica[Ticket], *, repair: bool) -> int:
    """Simulate one trusted round trip. Count both JSON bodies in UTF-8 bytes."""
    cursor = local.cursor
    assert cursor is not None
    if cursor.binding != engine.binding(_SCOPE):
        raise ValueError("scope changed")
    old = _read(local) if repair else {}
    request = _Request(cursor=cursor, hashes=_hashes(old.values()) if repair else None)
    sent = request.model_dump_json(exclude_none=True).encode()
    received = _Request.model_validate_json(sent)
    current = engine.sync(_SCOPE, received.cursor)
    assert current.start is None  # Both the ring and the durable history missed.
    if received.hashes is None:
        reply = current.model_dump_json().encode()
        frame = Frame[Ticket].model_validate_json(reply)
    else:
        dirty = {
            i for i, digest in _hashes(current.upserts).items() if received.hashes[i] != digest
        }
        reply = (
            _Repair(
                through=current.through,
                buckets=dirty,
                rows=tuple(row for row in current.upserts if _bucket(row.key) in dirty),
            )
            .model_dump_json()
            .encode()
        )
        patch = _Repair.model_validate_json(reply)
        kept = {row.key for row in patch.rows}
        frame = Frame[Ticket](
            start=cursor.seq,
            through=patch.through,
            upserts=patch.rows,
            removes=tuple(k for k in old if _bucket(k) in patch.buckets and k not in kept),
        )
    local.apply(frame)
    return len(sent) + len(reply)


def _verify(local: Replica[Ticket], expected: Frame[Ticket]) -> None:
    assert local.cursor == expected.through
    assert _read(local) == {row.key: row for row in expected.upserts}


@pytest.mark.benchmark
@pytest.mark.parametrize("changed", [0, 1, 60, 6000])
def test_expired_history_cost(changed: int) -> None:
    with closing(Journal(Ticket, retention=1)) as journal, closing(Replica(Ticket)) as local:
        engine = Engine(journal, capacity=1)
        engine.apply(edit(f"T{i}", 1, "open") for i in range(6000))
        initial = engine.sync(_SCOPE)
        engine.apply(edit(f"T{i}", 2, "done") for i in range(changed))
        # Force history expiry even if this reader saw no changes.
        engine.apply([edit("x", 1, "hidden", "other"), edit("y", 1, "hidden", "other")])
        expected = engine.sync(_SCOPE)
        samples: dict[bool, list[float]] = {False: [], True: []}
        sizes: dict[bool, int] = {}
        for trial in range(7):
            for repair in (False, True) if trial % 2 == 0 else (True, False):
                local.clear()
                local.apply(initial)
                start = perf_counter()
                sizes[repair] = _recover(engine, local, repair=repair)
                elapsed = (perf_counter() - start) * 1000
                _verify(local, expected)
                if trial:
                    samples[repair].append(elapsed)
        for repair, times in samples.items():
            print(f"{changed=} {repair=} bytes={sizes[repair]} median_ms={median(times):.1f}")
