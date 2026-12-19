"""Compare replay and a full rebuild through moves, evictions and reconnects."""

import random
import unittest

import pytest
from pydantic import BaseModel

from projection_kit import Observation, Row, Scope
from projection_kit.publication.engine import Engine
from projection_kit.replica.sqlite import Replica
from projection_kit.storage.journal import Journal


class Deployment(BaseModel):
    regions: list[str]


@pytest.mark.unit
class RebuildTests(unittest.TestCase):
    def test_randomized_reconnect(self) -> None:
        rng = random.Random(42)
        journal = Journal(Deployment, retention=12)
        replica = Replica(Deployment)
        self.addCleanup(journal.close)
        self.addCleanup(replica.close)
        engine = Engine(journal, capacity=4)
        scope = Scope(reader="one", policy_version="1", topics=frozenset({"west"}))
        expected = {}
        for revision in range(500):
            key = str(rng.randrange(20))
            region = rng.choice(["west", "east", None])
            row = None
            if region:
                row = Row[Deployment](
                    key=key,
                    topics=frozenset({region}),
                    value=Deployment(regions=[region, str(revision)]),
                )
            if region == "west":
                expected[key] = row
            else:
                expected.pop(key, None)
            engine.apply([Observation[Deployment](key=key, revision=revision, row=row)])
            if rng.randrange(8) == 0 or revision == 499:
                if rng.randrange(4) == 0:
                    engine = Engine(journal, capacity=4)
                frame = engine.sync(scope, replica.cursor)
                replica.apply(frame)
                assert replica.cursor is not None
                self.assertEqual(replica.cursor.seq, journal.head)
                for i in range(20):
                    self.assertEqual(replica.get(str(i)), expected.get(str(i)))

    def test_nested_mutation_cannot_rewrite_ring(self) -> None:
        journal = Journal(Deployment)
        self.addCleanup(journal.close)
        engine = Engine(journal)
        scope = Scope(reader="one", policy_version="1", topics=frozenset({"west"}))
        start = engine.sync(scope).through
        row = Row[Deployment](key="x", topics=scope.topics, value=Deployment(regions=["west"]))
        engine.apply([Observation[Deployment](key="x", revision=2, row=row)])
        row.value.regions.clear()
        engine.sync(scope, start).upserts[0].value.regions.clear()
        self.assertEqual(engine.sync(scope, start).upserts[0].value.regions, ["west"])
