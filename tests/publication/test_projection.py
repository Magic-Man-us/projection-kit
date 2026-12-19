import asyncio
import json
import sqlite3
import tempfile
import time
import unittest
from contextlib import AsyncExitStack, aclosing
from itertools import permutations
from pathlib import Path
from unittest.mock import AsyncMock, call, patch

import pytest

import projection_kit
from examples.tickets import Ticket, edit
from projection_kit import Observation, Page, Scope
from projection_kit.configuration.writer import PollSettings
from projection_kit.contracts.errors import (
    PaginationError,
    ReplayError,
    RevisionConflict,
    StorageError,
    TransientSourceError,
    WriterUnavailable,
)
from projection_kit.contracts.models import Frame
from projection_kit.ingestion.polling import Poller
from projection_kit.publication.engine import Engine
from projection_kit.replica.sqlite import Replica
from projection_kit.storage.journal import Journal
from projection_kit.synchronization.history import _checksum


def scope(*topics: str) -> Scope:
    return Scope(reader="B", policy_version="1", topics=frozenset(topics))


@pytest.mark.unit
class ProjectionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.j = Journal(Ticket, retention=6)
        self.addCleanup(self.j.close)
        self.e = Engine(self.j, capacity=4)
        self.s = scope("payments")
        self.r = Replica(Ticket)
        self.addCleanup(self.r.close)
        self.r.apply(self.e.sync(self.s))

    def test_replay_state_is_private(self) -> None:
        self.assertFalse(hasattr(projection_kit, "Ring"))
        self.assertFalse(hasattr(self.e, "ring"))
        self.assertEqual(self.e.head, 0)
        with self.assertRaises(AttributeError):
            object.__setattr__(self.e, "head", 42)

    def test_video_replay_and_floor(self) -> None:
        for i, key in enumerate(["T1", "T2", "T3", "T4", "T2", "T4", "T1"], 1):
            self.e.apply([edit(key, i, "open" if i <= 4 else "responded")])
            if i == 5:
                self.r.apply(self.e.sync(self.s, self.r.cursor))
        self.assertIsNone(self.e._ring.read(2, 7))
        self.assertEqual(len(self.e._ring.read(3, 7) or []), 4)
        frame = self.e.sync(self.s, self.r.cursor)
        self.assertEqual([r.key for r in frame.upserts], ["T4", "T1"])
        self.r.apply(Frame[Ticket].model_validate_json(frame.model_dump_json()))
        self.r.apply(frame)
        assert self.r.cursor is not None
        self.assertEqual(self.r.cursor.seq, 7)
        ticket = self.r.get("T2")
        assert ticket is not None
        self.assertEqual(ticket.value.status, "responded")

    def test_record_edit_leaves_unrelated_replica_rows_untouched(self) -> None:
        unchanged = edit("T1", 1, "open")
        self.e.apply([unchanged, edit("T2", 1, "open")])
        self.r.apply(self.e.sync(self.s))
        # A full rewrite can produce the right final values. Reject the writes themselves.
        for operation, ref in (("INSERT", "NEW"), ("UPDATE", "OLD"), ("DELETE", "OLD")):
            self.r.db.execute(
                f"""CREATE TEMP TRIGGER guard_{operation} BEFORE {operation} ON items
                    WHEN {ref}.key = 'T1' BEGIN SELECT RAISE(ABORT, 'T1 rewritten'); END"""
            )

        changed = edit("T2", 42, "closed")
        self.e.apply([changed])
        delta = self.e.sync(self.s, self.r.cursor)
        self.assertEqual((delta.start, delta.through.seq), (2, 3))
        self.assertEqual((delta.upserts, delta.removes), ((changed.row,), ()))
        self.r.apply(delta)
        self.assertEqual(self.r.get("T1"), unchanged.row)
        self.assertEqual(self.r.get("T2"), changed.row)
        self.assertEqual(self.r.cursor, delta.through)

    def test_cold_log_and_expiry(self) -> None:
        cur = self.r.cursor
        for i in range(6):
            self.e.apply([edit("a", i, str(i))])
        cold = Engine(self.j)
        self.assertEqual(cold.sync(self.s, cur).start, 0)
        self.e.apply([edit("a", 7, "done")])
        self.assertIsNone(self.e.sync(self.s, cur).start)

    def test_missing_history_replaces_incomplete_suffix(self) -> None:
        self.e.apply([edit("a", 1, "open"), edit("b", 1, "open"), edit("c", 1, "open")])
        with self.j.db:
            self.j.db.execute("DELETE FROM history WHERE seq=2")
        cold = Engine(self.j)
        frame = cold.sync(self.s, self.r.cursor)
        self.assertIsNone(frame.start)
        self.r.apply(frame)
        self.assertEqual(self.r.get("b"), edit("b", 1, "open").row)
        self.assertEqual(self.r.cursor, cold.sync(self.s).through)

    def test_history_checksum_protects_valid_edits_and_generation(self) -> None:
        base = self.e.sync(self.s)
        self.e.apply([edit("a", 1, "done"), edit("x", 1, "hidden", "other")])
        cold = Engine(self.j)
        payload = self.j.db.execute("SELECT payload FROM history WHERE seq=2").fetchone()[0]
        for data, checksum in (
            (payload.replace("other", "payments"), _checksum(self.j.generation, payload)),
            (payload, _checksum("another-generation", payload)),
            (payload, None),
        ):
            with self.j.db:
                self.j.db.execute(
                    "UPDATE history SET payload=?,checksum_v1=? WHERE seq=2", (data, checksum)
                )
            self.assertEqual(cold.sync(self.s, base.through), cold.sync(self.s))

    def test_invalid_utf8_history_falls_back_to_scoped_snapshot(self) -> None:
        base = self.e.sync(self.s)
        self.e.apply([edit("a", 1, "done"), edit("x", 1, "hidden", "other")])
        cold = Engine(self.j)
        with self.j.db:
            self.j.db.execute("UPDATE history SET payload=CAST(x'80' AS TEXT) WHERE seq=2")
        self.assertEqual(cold.sync(self.s, base.through), cold.sync(self.s))

    def test_unverified_history_requires_snapshot_until_pruned(self) -> None:
        with Journal(Ticket, retention=1) as journal:
            journal.apply([edit("a", 1, "old")])
            with journal.db:
                journal.db.execute("UPDATE history SET checksum_v1 = NULL")
            self.assertIsNone(journal.read(0, 1))
            changes = journal.apply([edit("a", 2, "new")])
            self.assertEqual(journal.read(1, 2), changes)

    def test_damaged_history_replaces_the_entire_interval(self) -> None:
        self.e.apply([edit("a", 1, "open")])
        base = self.e.sync(self.s)
        self.e.apply([edit("b", 1, "ok"), edit("a", 2, "done"), edit("x", 1, "hidden", "other")])
        cold = Engine(self.j)
        expected = cold.sync(self.s)
        payload = self.j.db.execute("SELECT payload FROM history WHERE seq=3").fetchone()[0]
        record = json.loads(payload)
        for invalid in (
            "{",
            json.dumps(dict(record, seq=2)),
            json.dumps(dict(record, before=None, after=None)),
            json.dumps(dict(record, before=dict(record["before"], key="wrong"))),
            json.dumps(dict(record, after=dict(record["after"], key="wrong"))),
        ):
            with self.subTest(payload=invalid):
                with self.j.db:
                    self.j.db.execute(
                        "UPDATE history SET payload=?,checksum_v1=? WHERE seq=3",
                        (invalid, _checksum(self.j.generation, invalid)),
                    )
                self.r.clear()
                self.r.apply(base)
                replacement = cold.sync(self.s, self.r.cursor)
                self.assertEqual(replacement, expected)
                self.r.apply(replacement)
                self.assertEqual(self.r.get("a"), edit("a", 2, "done").row)
                self.assertIsNone(self.r.get("x"))
                self.assertIsNone(self.r.get("wrong"))
                self.assertEqual(self.r.cursor, expected.through)

    def test_duplicate_and_tombstone(self) -> None:
        a = edit("a", 1, "open")
        self.assertEqual(self.e.apply([a, a]), 1)
        writes = self.j.db.total_changes
        self.assertEqual(self.e.apply([a]), 0)
        self.assertEqual(writes, self.j.db.total_changes)
        self.assertEqual(self.e.apply([edit("a", 2, "open")]), 0)
        self.e.apply([Observation[Ticket](key="a", revision=3, row=None)])
        self.assertEqual(self.e.apply([a]), 0)
        self.assertFalse(self.e.sync(self.s).upserts)

    def test_hidden_conflict_rejects_every_order_without_advancing(self) -> None:
        a, b, c = edit("x", 1, "open"), edit("x", 1, "conflict"), edit("x", 2, "new")
        for order in permutations((a, b, c)):
            with self.assertRaises(RevisionConflict):
                self.e.apply(iter(order), mark=8)
        self.assertEqual((self.j.watermark, self.e.head, self.j.head), (0, 0, 0))
        self.e.apply([a])
        with self.assertRaises(RevisionConflict):
            self.e.apply([c, b], mark=8)
        self.assertEqual((self.j.watermark, self.e.head, self.j.head), (0, 1, 1))

    def test_sqlite_interruption_after_history_insert(self) -> None:
        old, new = edit("a", 1, "old"), edit("a", 2, "new")
        self.e.apply([old], mark=10)
        self.j.db.execute("""CREATE TEMP TRIGGER interrupt BEFORE UPDATE ON state
            BEGIN SELECT RAISE(ABORT,'interrupted'); END""")
        with self.assertRaises(StorageError):
            self.e.apply([new], mark=20)
        self.assertEqual((self.j.head, self.e.head, self.j.watermark), (1, 1, 10))
        self.assertEqual(list(self.j.rows()), [old.row])
        self.assertEqual(self.j.db.execute("SELECT seq FROM history").fetchall(), [(1,)])
        self.j.db.execute("DROP TRIGGER interrupt")
        self.assertEqual(self.e.apply([new], mark=20), 1)
        self.assertEqual(self.e.apply([new], mark=20), 0)
        self.assertEqual((self.j.head, self.e.head, self.j.watermark), (2, 2, 20))

    def test_rollback(self) -> None:
        self.e.apply([edit("a", 1, "open")])
        with self.assertRaises(RevisionConflict):
            self.e.apply([edit("b", 1, "open"), edit("a", 1, "closed")], mark=8)
        self.assertEqual((self.j.watermark, self.e.head, self.j.head), (0, 1, 1))
        self.assertEqual(len(list(self.j.rows())), 1)

    def test_delayed_snapshot_cannot_restore_previous_grants(self) -> None:
        previous = self.e.sync(self.s)
        other = self.e.sync(scope("other"))
        self.r.clear()
        self.r.apply(other)
        with self.assertRaises(ReplayError):
            self.r.apply(previous)
        self.assertEqual(self.r.cursor, other.through)

    def test_movement_and_follow(self) -> None:
        self.e.apply([edit("a", 1, "open")])
        both = scope("payments", "a")
        old = self.e.sync(both).through
        self.r.apply(self.e.sync(self.s))
        self.e.apply([edit("a", 2, "open", "platform")])
        self.assertEqual(self.e.sync(self.s, self.r.cursor).removes, ("a",))
        self.assertEqual(len(self.e.sync(both, old).upserts), 1)
        self.assertIsNone(self.e.sync(scope("other"), old).start)
        self.assertFalse(self.e.sync(scope("other"), old).upserts)

    def test_gap_and_atomic_client(self) -> None:
        self.e.apply([edit("a", 1, "open")])
        c = self.e.sync(self.s).through
        self.e.apply([edit("b", 2, "open")])
        with self.assertRaises(ReplayError):
            self.r.apply(self.e.sync(self.s, c))
        self.r.db.execute("""CREATE TRIGGER fail BEFORE INSERT ON progress
                             BEGIN SELECT RAISE(ABORT, 'interrupt'); END""")
        with self.assertRaises(StorageError) as failure:
            self.r.apply(self.e.sync(self.s, self.r.cursor))
        self.assertIsInstance(failure.exception.__cause__, sqlite3.IntegrityError)
        self.assertIsNone(self.r.get("a"))
        assert self.r.cursor is not None
        self.assertEqual(self.r.cursor.seq, 0)

    def test_restart(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            path = str(Path(root) / "server.db")
            j = Journal(Ticket, path)
            e = Engine(j)
            old = e.sync(self.s).through
            e.apply([edit("a", 1, "new")], mark=9)
            j.close()
            j = Journal(Ticket, path)
            try:
                self.assertEqual(j.watermark, 9)
                self.assertEqual(Engine(j).sync(self.s, old).start, 0)
            finally:
                j.close()


@pytest.mark.unit
class LiveTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.j = Journal(Ticket)
        self.addCleanup(self.j.close)
        self.e = Engine(self.j, capacity=2)

    async def test_shared_live_work_keeps_reader_bindings_and_rows_private(self) -> None:
        grants = [scope("payments").model_copy(update={"reader": str(i)}) for i in range(100)]
        async with AsyncExitStack() as stack, asyncio.timeout(5):
            streams = [await stack.enter_async_context(aclosing(self.e.watch(g))) for g in grants]
            for stream in streams:
                await anext(stream)
            self.e.apply([edit("a", 1, "open")])
            self.e.apply([edit("a", 2, "closed")])
            with patch.object(self.e._ring, "get", wraps=self.e._ring.get) as lookup:
                frames = [await anext(stream) for stream in streams]
            self.assertEqual(lookup.call_count, 2)
            self.assertEqual(len({frame.through.binding for frame in frames}), 100)
            for grant, frame in zip(grants, frames, strict=True):
                self.assertEqual(frame.through.binding, self.e.binding(grant))
                self.assertEqual((frame.start, frame.through.seq), (0, 2))
                self.assertEqual([row.value.status for row in frame.upserts], ["closed"])
            self.assertIs(frames[0].upserts[0].topics, frames[1].upserts[0].topics)
            self.assertIsNot(frames[0].upserts[0].value, frames[1].upserts[0].value)
        self.assertFalse(self.e._plans)

    async def test_live_plans_separate_grants_and_lagging_readers(self) -> None:
        base = scope("payments")
        grants = [
            base,
            base.model_copy(update={"tenant_id": "other"}),
            base.model_copy(update={"policy_version": "2"}),
            scope("a"),
            base.model_copy(update={"reader": "slow"}),
        ]
        async with AsyncExitStack() as stack, asyncio.timeout(5):
            streams = [await stack.enter_async_context(aclosing(self.e.watch(g))) for g in grants]
            for stream in streams:
                await anext(stream)
            self.e.apply([edit("a", 1, "open")])
            with patch.object(self.e._ring, "get", wraps=self.e._ring.get) as lookup:
                for stream in streams[:-1]:
                    await anext(stream)
            self.assertEqual(lookup.call_count, 4)
            self.e.apply([edit("a", 2, "moved", "other")])
            fast = await anext(streams[0])
            by_key = await anext(streams[3])
            slow = await anext(streams[4])
            self.assertEqual((fast.start, fast.removes), (1, ("a",)))
            self.assertEqual(by_key.upserts[0].value.status, "moved")
            self.assertEqual((slow.start, slow.removes), (0, ("a",)))

    async def test_shared_plan_follows_active_readers(self) -> None:
        async with AsyncExitStack() as stack, asyncio.timeout(5):
            first, second, third = [
                await stack.enter_async_context(aclosing(self.e.watch(scope("payments"))))
                for _ in range(3)
            ]
            for stream in (first, second, third):
                await anext(stream)
            self.e.apply([edit("a", 1, "open")])
            with patch.object(self.e._ring, "get", wraps=self.e._ring.get) as lookup:
                await anext(first)
                await first.aclose()
                await anext(second)
                await anext(third)
                self.assertEqual(lookup.call_count, 1)
            await second.aclose()
            self.assertFalse(self.e._plans)
            self.e.apply([edit("a", 2, "closed")])
            self.assertEqual((await anext(third)).upserts[0].value.status, "closed")
            self.assertFalse(self.e._plans)

    async def test_targeted_wake(self) -> None:
        streams = [self.e.watch(scope(str(i))) for i in range(100)]
        for s in streams:
            await anext(s)
        self.e.apply([edit("a", 1, "open", "3")])
        self.assertEqual(
            sum(r.ready.is_set() for group in self.e._index.values() for r in group), 1
        )
        frame = await asyncio.wait_for(anext(streams[3]), 1)
        self.assertEqual(frame.upserts[0].key, "a")
        self.assertFalse(self.e._plans)
        for s in streams:
            await s.aclose()
        self.assertFalse(self.e._index)
        self.assertFalse(self.e._watchers)

    async def test_overflow_and_quiet_progress(self) -> None:
        stream = self.e.watch(scope("payments"), heartbeat=0.01)
        await anext(stream)
        for i in range(5):
            self.e.apply([edit("a", i, str(i))])
        self.assertEqual((await anext(stream)).upserts[0].value.status, "4")
        self.e.apply([edit("b", 8, "hidden", "other")])
        quiet = await anext(stream)
        self.assertEqual((quiet.through.seq, quiet.upserts), (6, ()))
        await stream.aclose()

    async def test_paused_reader_recovery_does_not_block_live_delivery(self) -> None:
        self.j.retention = 4
        grants = scope("payments")
        for lag in (2, 3, 5):
            with self.subTest(lag=lag):
                fast, slow = Replica(Ticket), Replica(Ticket)
                self.addCleanup(fast.close)
                self.addCleanup(slow.close)
                base = self.j.head
                self.e.apply([edit("remove", base + 1, "open")])
                async with (
                    aclosing(self.e.watch(grants)) as live,
                    aclosing(self.e.watch(grants)) as paused,
                    asyncio.timeout(2),
                ):
                    fast.apply(await anext(live))
                    slow.apply(await anext(paused))
                    for i in range(lag):
                        revision = base + i + 2
                        change = (
                            edit("keep", revision, str(revision))
                            if i
                            else Observation[Ticket](key="remove", revision=revision, row=None)
                        )
                        self.e.apply([change])
                        fast.apply(await anext(live))
                        self.assertEqual(fast.cursor, self.e.sync(grants).through)
                        for reader in self.e._index["payments"]:
                            self.assertLessEqual(len(reader.pending or []), self.e._ring.capacity)
                    with patch.object(self.j, "read", wraps=self.j.read) as read:
                        recovered = await anext(paused)
                    self.assertEqual(read.call_count, int(lag > self.e._ring.capacity))
                    self.assertEqual(recovered.start, None if lag > self.j.retention else base + 1)
                    slow.apply(recovered)
                    expected = self.e.sync(grants)
                    for replica in (fast, slow):
                        self.assertEqual(replica.cursor, expected.through)
                        self.assertIsNone(replica.get("remove"))
                        self.assertEqual(replica.get("keep"), expected.upserts[0])
                self.assertFalse(self.e._index)

    async def test_failure_and_retry(self) -> None:
        src = AsyncMock()
        page = Page[Ticket](observations=(edit("a", 1, "open"),), next_token="two")
        src.fetch.side_effect = [page, TimeoutError(), page, Page[Ticket](observations=())]
        poller = Poller(self.e, src, settings=PollSettings(interval=0.001))
        with self.assertRaises(TimeoutError):
            await poller.scan()
        self.assertEqual(self.j.watermark, 0)
        self.assertEqual(await poller.scan(), 0)
        self.assertEqual(self.j.head, 1)
        self.assertEqual(src.fetch.call_args_list[2].args[:2], src.fetch.call_args_list[3].args[:2])
        self.assertGreater(self.j.watermark, 0)

    async def test_pace_before_cutoff(self) -> None:
        source = AsyncMock()
        source.fetch.return_value = Page[Ticket](observations=())
        poller = Poller(self.e, source)
        clock = [100]

        async def advance(delay: float) -> None:
            clock[0] += 100

        with (
            patch("projection_kit.ingestion.scheduling.asyncio", wraps=asyncio) as loop,
            patch("projection_kit.ingestion.polling.time", wraps=time) as timer,
        ):
            loop.sleep = advance
            timer.time_ns.side_effect = lambda: clock[0] * 1_000_000
            await poller.scan()
        self.assertEqual(source.fetch.call_args.args, (0, 200, None))

    async def test_blank_cursor_stops_before_first_commit(self) -> None:
        src = AsyncMock()
        src.fetch.return_value = Page[Ticket](observations=(edit("a", 1, "open"),), next_token=" ")
        with self.assertRaises(PaginationError):
            await Poller(self.e, src, settings=PollSettings(interval=0.001)).scan()
        self.assertEqual(src.fetch.await_count, 1)

    async def test_cycle_stops_before_checkpoint(self) -> None:
        src = AsyncMock()
        src.fetch.return_value = Page[Ticket](observations=(), next_token="same")
        with self.assertRaises(PaginationError):
            await Poller(self.e, src, settings=PollSettings(interval=0.001)).scan()
        self.assertEqual(self.j.watermark, 0)

    async def test_retry_logs_only_safe_context_and_cancellation_propagates(self) -> None:
        poller = Poller(self.e, AsyncMock())
        with (
            patch.object(
                poller,
                "scan",
                side_effect=[
                    TransientSourceError("sensitive upstream body"),
                    1,
                    asyncio.CancelledError(),
                ],
            ),
            patch("projection_kit.ingestion.scheduling.asyncio.sleep") as sleep,
            self.assertLogs("projection_kit.ingestion.scheduling", level="INFO") as captured,
            self.assertRaises(asyncio.CancelledError),
        ):
            await poller.run()
        self.assertEqual(sleep.await_args_list, [call(1), call(0)])
        self.assertEqual([r.levelname for r in captured.records], ["WARNING", "INFO"])
        self.assertNotIn("sensitive upstream body", str(vars(captured.records[0])))

    async def test_checkpoint_throttles_idle_writes_without_widening_windows(self) -> None:
        src = AsyncMock()
        src.fetch.return_value = Page[Ticket](observations=())
        poller = Poller(
            self.e, src, settings=PollSettings(interval=0.001, overlap_ms=0, checkpoint_ms=60_000)
        )
        # Process-wide clock patches also affect timestamped asyncio diagnostics.
        with patch("projection_kit.ingestion.polling.time", wraps=time) as timer:
            timer.time_ns.side_effect = [v * 1_000_000 for v in (1000, 2000, 3000, 61000)]
            await poller.scan()
            writes = self.j.db.total_changes
            await poller.scan()
            await poller.scan()
            self.assertEqual(self.j.db.total_changes, writes)
            self.assertEqual(src.fetch.call_args.args[:2], (2000, 3000))
            await poller.scan()
            self.assertEqual(self.j.watermark, 61000)


@pytest.mark.unit
def test_direct_stores_close_after_an_exception(tmp_path: Path) -> None:
    with pytest.raises(RuntimeError, match="consumer failed"):
        with (
            Journal(Ticket, tmp_path / "journal.db") as journal,
            Replica(Ticket, tmp_path / "local.db") as local,
        ):
            owner = Engine(journal)
            base = owner.sync(scope("payments")).through
            owner.apply([edit("a", 1, "new")])
            local.apply(owner.sync(scope("payments")))
            raise RuntimeError("consumer failed")
    with pytest.raises(WriterUnavailable):
        owner.sync(scope("payments"), base)
    for db in (journal.db, local.db):
        with pytest.raises(sqlite3.ProgrammingError):
            db.execute("SELECT 1")
    with Replica(Ticket, tmp_path / "local.db") as reopened:
        assert reopened.get("a") == edit("a", 1, "new").row
