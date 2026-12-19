"""Trusted in-process repair checks. No network recovery is enabled."""

import unittest
from unittest.mock import AsyncMock

import pytest

from examples.tickets import Ticket, edit
from projection_kit import Scope
from projection_kit.contracts.errors import ReplayError, StorageError
from projection_kit.publication.engine import Engine
from projection_kit.replica.sqlite import Replica
from projection_kit.storage.journal import Journal
from projection_kit.synchronization.receipts import channel_key, sign
from tests.support.repair_reference import repair

SECRET = b"s" * 32
KEY = channel_key(SECRET, "tickets")
VIEW = Scope(reader="r", policy_version="1", topics=frozenset({"payments"}), tenant_id="A")


@pytest.mark.integration
class RepairTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        journal = Journal(Ticket, retention=1)
        self.addCleanup(journal.close)
        self.owner = Engine(journal, capacity=1, chunk_size=1)
        self.owner.apply([edit("one", 1, "open"), edit("two", 1, "open")])
        self.local = Replica(Ticket)
        self.addCleanup(self.local.close)
        initial = self.owner.sync(VIEW)
        self.old = sign(KEY, initial.through)
        self.local.apply(initial, resume=self.old)
        self.auth = AsyncMock(return_value=VIEW)

    async def run_repair(self, limit: int = 10) -> int:
        return await repair(self.owner, self.local, self.auth, "tickets", SECRET, limit=limit)

    async def test_same_sequence_payload_damage(self) -> None:
        with self.local.db as db:
            db.execute("UPDATE items SET payload=replace(payload,'open','broken') WHERE key='one'")
            db.execute("""CREATE TRIGGER untouched BEFORE INSERT ON items WHEN NEW.key='two'
                          BEGIN SELECT RAISE(ABORT,'rewrote unrelated key'); END""")
        assert await self.run_repair() == 1
        assert self.local.get("one") == edit("one", 1, "open").row
        assert self.local.resume == self.old
        count = db.total_changes
        assert await self.run_repair() == 0
        assert db.total_changes == count

    async def test_expired_history_removal_missing_row_and_budget(self) -> None:
        self.owner.apply([edit("one", 2, "hidden", "private"), edit("three", 1, "new")])
        assert self.owner.sync(VIEW, self.old.cursor).start is None
        with self.local.db as db:
            db.execute("DELETE FROM items WHERE key='two'")
        with pytest.raises(ReplayError, match="budget"):
            await self.run_repair(limit=2)
        assert self.local.resume == self.old and self.local.get("one") is not None
        assert await self.run_repair(limit=3) == 3
        assert self.local.get("one") is None
        assert self.local.get("two") == edit("two", 1, "open").row
        assert self.local.get("three") == edit("three", 1, "new").row
        assert self.local.resume == sign(KEY, self.owner.sync(VIEW).through)

    async def test_changed_grants_invalid_receipt_and_other_dataset(self) -> None:
        self.owner.apply([edit("one", 2, "new")])
        for change in (
            {"tenant_id": "B"},
            {"reader": "other"},
            {"policy_version": "2"},
            {"topics": frozenset({"other"})},
        ):
            self.auth.return_value = VIEW.model_copy(update=change)
            with pytest.raises(ReplayError):
                await self.run_repair()
        self.auth.return_value = VIEW
        with pytest.raises(ReplayError):
            await repair(self.owner, self.local, self.auth, "other", SECRET, limit=1)
        self.auth.side_effect = [VIEW, None]
        with pytest.raises(ReplayError, match="authorization"):
            await self.run_repair()
        assert self.local.resume == self.old
        assert self.local.get("one") == edit("one", 1, "open").row
        self.auth.side_effect = None
        with self.local.db as db:
            db.execute(
                "UPDATE progress SET token=?", (sign(b"x" * 32, self.old.cursor).model_dump_json(),)
            )
        with pytest.raises(ReplayError, match="receipt"):
            await self.run_repair()

    async def test_concurrent_edit_replays_after_frozen_head(self) -> None:
        self.owner.apply([edit("one", 2, "changed")])
        frozen = self.owner.sync(VIEW).through

        async def grants() -> Scope:
            if self.auth.await_count == 2:
                self.owner.apply([edit("one", 3, "later")])
            return VIEW

        self.auth.side_effect = grants
        assert await self.run_repair() == 1
        assert self.local.resume == sign(KEY, frozen)
        assert self.local.get("one") == edit("one", 2, "changed").row
        delta = self.owner.sync(VIEW, self.local.cursor)
        assert delta.start == frozen.seq
        self.local.apply(delta, resume=sign(KEY, delta.through))
        assert self.local.get("one") == edit("one", 3, "later").row

    async def test_rollback_on_verification_or_receipt_failure(self) -> None:
        self.owner.apply([edit("one", 2, "new"), edit("three", 1, "new")])
        db = self.local.db
        for operation in ("INSERT", "UPDATE"):
            db.execute(f"""CREATE TRIGGER corrupt AFTER {operation} ON items BEGIN
                         DELETE FROM items WHERE key='two'; END""")
            with pytest.raises(ReplayError, match="root mismatch"):
                await self.run_repair()
            assert self.local.get("two") is not None and self.local.get("three") is None
            db.execute("DROP TRIGGER corrupt")
        db.execute("""CREATE TRIGGER fail BEFORE INSERT ON progress BEGIN
                     SELECT RAISE(ABORT,'interrupted'); END""")
        with pytest.raises(StorageError):
            await self.run_repair()
        assert self.local.resume == self.old
        assert self.local.get("one") == edit("one", 1, "open").row
        db.execute("DROP TRIGGER fail")
        assert await self.run_repair() == 2

    async def test_partial_transfer_and_advanced_replica(self) -> None:
        from contextlib import aclosing

        self.owner.apply([edit("one", 2, "new")])
        async with aclosing(self.owner.catchup(VIEW)) as frames:
            self.local.apply(await anext(frames))
            with pytest.raises(ReplayError, match="replica changed"):
                await self.run_repair()
        self.local.discard_staging()

        async def grants() -> Scope:
            if self.auth.await_count == 2:
                self.owner.apply([edit("two", 2, "later")])
                fresh = self.owner.sync(VIEW)
                self.local.apply(fresh, resume=sign(KEY, fresh.through))
            return VIEW

        self.auth.reset_mock()
        self.auth.side_effect = grants
        with pytest.raises(ReplayError, match="replica changed"):
            await self.run_repair()
        assert self.local.get("two") == edit("two", 2, "later").row

    async def test_numeric_type_change_with_identical_v1_hash(self) -> None:
        from pydantic import BaseModel

        from projection_kit import Observation, Row

        class Number(BaseModel):
            amount: int | float

        def change(amount: int | float, revision: int) -> Observation[Number]:
            row = Row[Number](key="n", topics=VIEW.topics, value=Number(amount=amount))
            return Observation[Number](key=row.key, revision=revision, row=row)

        journal = Journal(Number)
        self.addCleanup(journal.close)
        owner = Engine(journal)
        local = Replica(Number)
        self.addCleanup(local.close)
        owner.apply([change(1, 1)])
        first = owner.sync(VIEW)
        local.apply(first, resume=sign(KEY, first.through))
        assert owner.apply([change(1.0, 2)]) == 1
        assert await repair(owner, local, self.auth, "tickets", SECRET, limit=1) == 1
        result = local.get("n")
        assert result and type(result.value.amount) is float
