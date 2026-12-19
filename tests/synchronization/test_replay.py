"""Journal replay and live delivery must agree as records move between grants."""

import pytest

from examples.tickets import Ticket
from projection_kit import Row, Scope
from projection_kit.contracts.models import Change, Contracts
from projection_kit.synchronization.history import decode_history, history_record
from projection_kit.synchronization.visibility import coalesce, visibility_key

pytestmark = pytest.mark.unit


def test_replay_uses_the_last_visible_operation_per_key() -> None:
    contracts = Contracts(Ticket)
    before = Row[Ticket](key="one", topics=frozenset({"a"}), value=Ticket(status="open"))
    after = Row[Ticket](key="one", topics=frozenset({"b"}), value=Ticket(status="closed"))
    changes = [
        Change[Ticket](seq=1, key="one", before=None, after=before),
        Change[Ticket](seq=2, key="one", before=before, after=after),
    ]
    records = [history_record("journal", change)[1:] for change in changes]
    replay = decode_history(contracts.change, records, 0, 2, "journal")
    assert replay == changes
    for topic, expected in (("a", {"one": None}), ("b", {"one": after}), ("c", {})):
        scope = Scope(reader="first", policy_version="1", topics=frozenset({topic}))
        other = scope.model_copy(update={"reader": "second"})
        assert visibility_key(scope) == visibility_key(other)
        assert coalesce(scope, changes) == expected == coalesce(other, replay)


def test_replay_rejects_the_entire_interval_on_a_gap_or_generation_change() -> None:
    contracts = Contracts(Ticket)
    row = Row[Ticket](key="one", topics=frozenset({"a"}), value=Ticket(status="open"))
    change = Change[Ticket](seq=1, key="one", before=None, after=row)
    record = history_record("journal", change)[1:]
    assert decode_history(contracts.change, [record, record], 0, 2, "journal") is None
    assert decode_history(contracts.change, [record], 0, 2, "journal") is None
    assert decode_history(contracts.change, [record], 0, 1, "replacement") is None
