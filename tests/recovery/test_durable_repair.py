"""Restart recovery, with full inventories prohibited after bootstrap."""

import asyncio
import shutil
import sqlite3
from collections.abc import Iterable
from contextlib import closing
from pathlib import Path
from time import perf_counter
from unittest.mock import patch as mock_patch

import httpx
import pytest
from pydantic import BaseModel
from starlette.types import Message

from examples.tickets import Ticket, edit
from projection_kit import Observation, Row, Scope
from projection_kit._recovery.bootstrap import prime
from projection_kit._recovery.checkpoint import restore
from projection_kit._recovery.index import Index, IndexCache
from projection_kit._recovery.protocol import Offer, Patch
from projection_kit.api import create_app
from projection_kit.engine import Engine
from projection_kit.errors import WriterUnavailable
from projection_kit.journal import Journal
from projection_kit.models import Resume
from projection_kit.wire import ResponseEnvelope
from tests.support.host import identify
from tests.support.loopback import receive_once
from tests.support.merkle_reference import replica_tree, tree_from_rows

pytestmark = pytest.mark.integration


class Query(BaseModel):
    pass


def grants(team: str) -> Scope:
    return Scope(reader=team, policy_version="1", topics=frozenset({"common", team}))


async def authorize(token: str, query: Query) -> Scope:
    return grants(token)


class Measured(Journal[Ticket]):
    reads = 0

    def rows(self) -> Iterable[Row[Ticket]]:
        raise AssertionError("full inventory after restart")

    async def _branch_rows(self, prefix: str, limit: int) -> list[str]:
        data = await super()._branch_rows(prefix, limit)
        self.reads += len(data)
        return data


def test_watermark_only_commit_preserves_repair_clocks() -> None:
    with closing(Journal(Ticket)) as db:
        db.apply([edit("a", 1, "open")], 5)
        db.db.execute("""CREATE TRIGGER forbid_rewrite BEFORE UPDATE OF head,repair_v1 ON state
                         BEGIN SELECT RAISE(ABORT,'unexpected repair write'); END""")
        db.apply([], 6)
        assert (db.head, db.watermark) == (1, 6)


def test_composed_journal_can_restore_without_subclassing() -> None:
    class Adapter:
        def __init__(self, db: Journal[Ticket]):
            self.model = db.model
            self.generation = db.generation
            self.head = db.head
            self.watermark = db.watermark
            self.rows = db.rows
            self.read = db.read
            self.apply = db.apply
            self._save_view = db._save_view
            self._load_view = db._load_view
            self._branch_rows = db._branch_rows

    async def check() -> None:
        with closing(Journal(Ticket)) as db:
            scope = grants("red")
            db.apply([edit("a", 1, "open", "red")])
            owner = Engine[Ticket](Adapter(db))
            async for _ in prime(owner, scope, owner.catchup(scope)):
                pass
            reopened = Engine[Ticket](Adapter(db))
            restored = await restore(reopened, scope)
            assert restored is not None
            with mock_patch.object(db, "_branch_rows", side_effect=WriterUnavailable("lost lease")):
                fenced = await restore(Engine[Ticket](Adapter(db)), scope)
                assert fenced is not None
                with pytest.raises(WriterUnavailable, match="lost lease"):
                    await fenced.select(tuple(fenced.branches))

    asyncio.run(check())


def test_restore_after_delete_move_and_corruption(tmp_path: Path) -> None:
    path = str(tmp_path / "journal")
    scope = grants("red")

    async def check() -> None:
        with closing(Journal(Ticket, path, retention=1)) as db:
            engine = Engine(db)
            engine.apply([edit(str(i), 1, "open", "red") for i in range(300)])
            async for _ in prime(engine, scope, engine.catchup(scope)):
                pass
            engine.apply(
                [
                    Observation[Ticket](key="1", revision=2, row=None),
                    edit("2", 2, "hidden", "blue"),
                    edit("3", 2, "done", "red"),
                ]
            )
            expected = tree_from_rows(engine.sync(scope).upserts, False)
        with closing(Measured(Ticket, path, retention=1)) as journal:
            owner = Engine(journal, capacity=1)
            view = await restore(owner, scope)
            assert view and view.root == expected.root and view.branches == expected.branches
            assert 0 < journal.reads < 30
            assert not await restore(owner, grants("blue"))
            assert not await restore(owner, scope.model_copy(update={"policy_version": "2"}))
            assert not await restore(owner, scope.model_copy(update={"tenant_id": "new"}))
            journal.reads = 0
            again = await restore(owner, scope.model_copy(update={"reader": "other"}))
            assert again and again.root == view.root and not journal.reads
            changed = expected.leaves["4"][0]
            untouched = next(
                p for p in view.branches if p not in {changed, expected.leaves["5"][0]}
            )
            owner.apply([edit("4", 2, "updated", "red")])
            assert await view.select((changed,))
            owner.apply([edit("5", 2, "changed", "red")])
            assert await view.select((changed,)) is None
            stable = await view.select((untouched,))
            assert stable and stable.branches == {untouched: expected.branches[untouched]}
            journal.db.execute("UPDATE repair_views SET manifest='broken'")
            assert await restore(owner, scope) is None

    asyncio.run(check())


@pytest.mark.benchmark
def test_concurrent_restart(tmp_path: Path) -> None:
    """Run the actual ASGI SSE and HTTP reply path. Each cohort starts from a reopened file."""
    path = str(tmp_path / "users")
    url = "/v1/sync"
    secret = b"d" * 32
    teams = [f"group-{i}" for i in range(100)]
    headers = {"X-Projection-Repair": "v1"}
    initial: dict[str, Resume] = {}
    proofs: dict[str, Index] = {}
    expected: dict[str, str] = {}

    async def seed() -> None:
        with closing(Journal(Ticket, path, retention=1)) as db:
            owner = Engine(db, capacity=1, chunk_size=2000)
            for start in range(0, 100000, 500):
                owner.apply(
                    [
                        edit(str(i), 1, "open", "common" if i < 100 else teams[i % 100])
                        for i in range(start, start + 500)
                    ]
                )
            app = create_app(owner, Query, authorize, identify=identify, signing_key=secret)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test", headers=headers
            ) as client:
                for team in teams:
                    reply = await client.post(
                        url,
                        json={"request_id": team, "data": {}, "live": False},
                        headers={"Authorization": "Bearer " + team},
                    )
                    frame = ResponseEnvelope[Ticket].model_validate_json(
                        reply.text.splitlines()[1][6:]
                    )
                    assert len(frame.data.upserts) == 1099 and frame.resume
                    initial[team] = frame.resume
                    proofs[team] = Index.build(grants(team), frame.data.upserts)
                    expected[team] = tree_from_rows(
                        (
                            r
                            if r.key != "0"
                            else r.model_copy(update={"value": Ticket(status="done")})
                            for r in frame.data.upserts
                        ),
                        False,
                    ).root
            owner.apply([edit("0", 2, "done", "common"), edit("hidden", 1, "private", "hidden")])

    async def run(n: int) -> None:
        # Identical checkpoint, elapsed history and edit for every cohort.
        copy = shutil.copyfile(path, tmp_path / f"cohort-{n}")
        with closing(Measured(Ticket, str(copy), retention=1)) as db:
            owner = Engine(db, capacity=1)
            app = create_app(owner, Query, authorize, identify=identify, signing_key=secret)
            barrier = asyncio.Barrier(n)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test", headers=headers
            ) as client:

                async def recover(team: str) -> float:
                    auth = {"Authorization": "Bearer " + team}
                    receipt = initial[team]
                    req = client.build_request(
                        "POST",
                        url,
                        json={
                            "request_id": team,
                            "data": {},
                            "resume": receipt.model_dump(mode="json"),
                            "live": False,
                        },
                        headers=auth,
                    )
                    events: list[str] = []

                    async def send(message: Message) -> None:
                        if message["type"] != "http.response.body" or not message.get("body"):
                            return
                        event, raw = message["body"].decode().splitlines()[:2]
                        data = raw.removeprefix("data: ")
                        events.append(event)
                        if event == "event: repair_offer":
                            offer = Offer.model_validate_json(data)
                            assert offer.root == expected[team]
                            before = proofs[team]
                            prefixes = tuple(
                                p for p, d in before.branches.items() if offer.branches.get(p) != d
                            )
                            assert len(prefixes) == 1
                            subset = before.select(prefixes)
                            assert subset
                            answer = subset.answer(offer)
                            await barrier.wait()
                            ack = await client.post(
                                url, headers=auth, json=answer.model_dump(mode="json")
                            )
                            assert ack.status_code == 200
                        else:
                            assert event == "event: repair_patch"
                            patch = Patch[Ticket].model_validate_json(data)
                            assert (
                                patch.upserts == (edit("0", 2, "done", "common").row,)
                                and not patch.removes
                            )
                            assert (
                                patch.resume.cursor.seq == owner.head
                                and patch.resume.cursor.binding == owner.binding(grants(team))
                            )

                    start = perf_counter()
                    await app(
                        {
                            "type": "http",
                            "asgi": {"spec_version": "2.4"},
                            "method": "POST",
                            "path": url,
                            "query_string": b"",
                            "headers": [(k.lower(), v) for k, v in req.headers.raw],
                        },
                        receive_once(req.content),
                        send,
                    )
                    assert events == ["event: repair_offer", "event: repair_patch"]
                    return (perf_counter() - start) * 1000

                start = perf_counter()
                async with asyncio.timeout(60):
                    times = sorted(await asyncio.gather(*(recover(team) for team in teams[:n])))
                print(
                    f"{n=} wall_ms={(perf_counter() - start) * 1000:.2f} p50={times[n // 2 - 1]:.2f} p95={times[(95 * n - 1) // 100]:.2f} max={times[-1]:.2f} rows={db.reads}"
                )
                assert 0 < db.reads < 1000

    async def exercise() -> None:
        await seed()
        for n in (10, 50, 100):
            await run(n)

    asyncio.run(exercise())


def test_clock_rollback_migration_and_cache_invalidation(tmp_path: Path) -> None:
    import sqlite3

    from projection_kit.errors import StorageError

    path = str(tmp_path / "legacy")
    original = edit("1", 1, "old", "red").row
    assert original
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("CREATE TABLE current (key TEXT PRIMARY KEY,revision INTEGER,payload TEXT)")
        db.execute("INSERT INTO current VALUES ('1',1,?)", (original.model_dump_json(),))

    async def check() -> None:
        scope = grants("red")
        with closing(Journal(Ticket, path, retention=1)) as journal:
            owner = Engine(journal)
            owner.apply([edit("2", 1, "extra", "red")])
            async for _ in prime(owner, scope, owner.catchup(scope)):
                pass
            from projection_kit._recovery.checkpoint import lookup

            writes = journal.db.total_changes
            assert await lookup(owner, scope, False)
            assert journal.db.total_changes == writes
            before = await restore(owner, scope)
            assert before and await before.select(tuple(before.branches))
            journal.db.execute(
                "CREATE TRIGGER fail BEFORE UPDATE ON state BEGIN SELECT RAISE(ABORT,'rollback'); END"
            )
            with pytest.raises(StorageError):
                owner.apply([edit("1", 2, "changed", "red")])
            journal.db.execute("DROP TRIGGER fail")
            unchanged = await restore(owner, scope)
            assert unchanged and unchanged.root == before.root
            owner.apply([edit("1", 2, "changed", "red")])
            after = await restore(owner, scope)
            assert after and after.root != before.root
            assert after.root == tree_from_rows(owner.sync(scope).upserts, False).root
            journal.db.execute("UPDATE state SET repair_v1='broken'")
            journal.db.commit()
            assert await restore(owner, scope) is None
            owner.apply([edit("2", 2, "fixed", "red")])
            rebuilt = await restore(owner, scope)
            assert rebuilt and rebuilt.root == tree_from_rows(owner.sync(scope).upserts, False).root

    asyncio.run(check())


def test_checkpoint_formats_capacity_and_overflow(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from projection_kit._recovery.checkpoint import checkpoint

    async def check() -> None:
        with closing(Journal(Ticket, str(tmp_path / "views"))) as db:
            owner = Engine(db)
            owner.apply([edit(str(i), 1, "open", "common") for i in range(500)])
            scope = grants("red")
            records = owner.sync(scope).upserts
            for typed in (True, False):
                await checkpoint(owner, Index.build(scope, records, typed), owner.head)
            python = await restore(owner, scope, True)
            portable = await restore(owner, scope)
            assert python and portable and python.root != portable.root
            assert python.root == tree_from_rows(records, True).root
            assert portable.root == tree_from_rows(records, False).root
            monkeypatch.setattr("projection_kit._recovery.checkpoint.MAX_SOURCE_ROWS", 1)
            owner.apply([edit(str(i), 2, "closed", "common") for i in range(5)])
            assert await restore(owner, scope) is None
            monkeypatch.setattr("projection_kit.journal.MAX_VIEWS", 2)
            other = grants("blue")
            await checkpoint(owner, Index.build(other, owner.sync(other).upserts), owner.head)
            assert db.db.execute("SELECT count(*) FROM repair_views").fetchone() == (2,)
            assert await restore(owner, other)
            assert await restore(owner, scope, True) is None

    asyncio.run(check())


@pytest.mark.parametrize("seq", [None, 1, 999, "invalid"])
def test_rebuilt_checkpoint_replaces_damaged_metadata(tmp_path: Path, seq: object) -> None:
    path = str(tmp_path / "journal")
    scope = grants("blue")

    async def check() -> None:
        with closing(Journal(Ticket, path)) as db:
            owner = Engine(db)
            owner.apply([edit("1", 1, "open", "common")])
            async for _ in prime(owner, scope, owner.catchup(scope)):
                pass
            with db.db:
                db.db.execute("UPDATE repair_views SET seq=?, manifest=NULL", (seq,))
            assert await restore(owner, scope) is None
        with closing(Journal(Ticket, path)) as db:
            owner = Engine(db)
            async for _ in prime(owner, scope, owner.catchup(scope)):
                pass
            expected = tree_from_rows(owner.sync(scope).upserts, False)
        with closing(Measured(Ticket, path)) as reopened:
            view = await restore(Engine(reopened), scope)
            assert view and view.root == expected.root and not reopened.reads

    asyncio.run(check())


def test_invalid_sqlite_checkpoint_types_preserve_journal_writes(tmp_path: Path) -> None:
    async def check() -> None:
        with closing(Journal(Ticket, str(tmp_path / "damaged"))) as db:
            owner = Engine(db)
            scope = grants("blue")
            owner.apply([edit("1", 1, "open", "common")])
            async for _ in prime(owner, scope, owner.catchup(scope)):
                pass
            with db.db:
                db.db.execute("UPDATE state SET repair_v1=x'ff'")
            assert await restore(owner, scope) is None
            owner.apply([edit("1", 2, "updated", "common")])
            assert owner.head == 2
            with db.db:
                db.db.execute("UPDATE repair_views SET manifest=x'00'")
            assert await restore(owner, scope) is None

    asyncio.run(check())


@pytest.mark.parametrize("count", [6000, pytest.param(100000, marks=pytest.mark.benchmark)])
def test_python_eviction_and_restart(
    tmp_path: Path, count: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Recover the same Python replica after real LRU displacement and journal reopen."""
    from projection_kit._recovery.checkpoint import Restored, lookup
    from projection_kit._recovery.stream import Session, repair
    from projection_kit.models import Cursor
    from projection_kit.replica import Replica

    path = str(tmp_path / "owner.db")
    scope = grants("red")

    async def run() -> None:
        with closing(Replica(Ticket, str(tmp_path / "mirror.db"))) as local:
            for restart in (False, True):
                start = perf_counter()
                connection = sqlite3.connect(path)
                if restart:
                    connection.set_progress_handler(lambda: 1, 50000)
                with mock_patch("sqlite3.connect", return_value=connection):
                    journal = Measured(Ticket, path, retention=1)
                with closing(journal) as db:
                    owner = Engine(db, capacity=1)
                    if not restart:
                        for first in range(0, count, 500):
                            owner.apply(
                                edit(str(i), 1, "open", "red") for i in range(first, first + 500)
                            )
                        with monkeypatch.context() as patch:
                            patch.setattr(db, "rows", lambda: Journal.rows(db))
                            async for frame in prime(owner, scope, owner.catchup(scope), True):
                                final = not frame.chunk or frame.chunk.final
                                receipt = (
                                    Resume(cursor=frame.through, signature="a" * 64)
                                    if final
                                    else None
                                )
                                local.apply(frame, resume=receipt)
                        assert owner._repairs.get(scope, True)
                        for other in ("blue", "green"):
                            owner._repairs.install(Index.build(grants(other), [], True))
                        owner.apply(
                            [edit("0", 2, "closed", "red"), edit("x", 1, "hidden", "other")]
                        )
                        start = perf_counter()
                    base = local.cursor
                    assert base and owner._expired(base.seq) and not owner._repairs.get(scope, True)
                    # Detect bulk SQL even if it bypasses Journal.rows.
                    db.db.set_progress_handler(lambda: 1, 50000)
                    summary = await lookup(owner, scope, True)
                    assert isinstance(summary, Restored)
                    session = Session({}, b"test", verify=False, typed=True)
                    receipt = Resume(
                        cursor=Cursor(binding=base.binding, seq=owner.head), signature="b" * 64
                    )
                    offer = None
                    key = str(int(restart))
                    async for part in repair(
                        session, "", "recover", base, owner, scope, receipt, summary
                    ):
                        if isinstance(part, Offer):
                            offer = part
                            assert session.accept(local._answer(part))
                        else:
                            assert offer and isinstance(part, Patch) and not part.removes
                            assert [r.key for r in part.upserts] == [key]
                            local._repair(offer, part)
                    elapsed = (perf_counter() - start) * 1000
                    db.db.set_progress_handler(None, 0)
                    assert (
                        local.resume == receipt
                        and local.get(key) == edit(key, 2, "closed", "red").row
                    )
                    assert 0 < db.reads < 4096
                    print(f"{count=} {restart=} rows={db.reads} ms={elapsed:.2f}")
                    assert replica_tree(local).root == summary.root
                    if not restart:
                        owner.apply(
                            [edit("1", 2, "closed", "red"), edit("y", 1, "hidden", "other")]
                        )

    asyncio.run(run())


@pytest.mark.parametrize("mode", ["v1", "py-v1"])
@pytest.mark.parametrize("failure", ["seed", "warm", "refresh", "load", "branch"])
def test_checkpoint_failure_preserves_delivery(
    mode: str, failure: str, caplog: pytest.LogCaptureFixture
) -> None:
    async def check() -> None:
        with closing(Journal(Ticket, retention=1)) as db:
            owner = Engine(db, capacity=1)
            owner.apply([edit("a", 1, "open", "red")])
            app = create_app(owner, Query, authorize, identify=identify, signing_key=b"k" * 32)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://test",
                headers={"Authorization": "Bearer red", "X-Projection-Repair": mode},
            ) as client:

                async def read(resume: Resume | None) -> ResponseEnvelope[Ticket]:
                    result = await client.post(
                        "/v1/sync",
                        json={
                            "request_id": "r",
                            "data": {},
                            "live": False,
                            "resume": resume.model_dump(mode="json") if resume else None,
                        },
                    )
                    assert result.text.startswith("event: projection"), result.text
                    return ResponseEnvelope[Ticket].model_validate_json(
                        result.text.splitlines()[1][6:]
                    )

                resume = None
                if failure != "seed":
                    resume = (await read(None)).resume
                    assert resume
                    owner.apply([edit("a", 2, "done", "red"), edit("b", 1, "private", "blue")])
                    if failure != "warm":
                        owner._repairs = IndexCache()
                if failure == "load":
                    db.db.execute("DROP TABLE repair_views")
                elif failure == "branch":
                    db.db.execute("DROP INDEX repair_paths")
                else:
                    db.db.execute(
                        "CREATE TRIGGER fail BEFORE INSERT ON repair_views BEGIN SELECT RAISE(ABORT,'offline'); END"
                    )
                reply = await read(resume)
                assert reply.resume and reply.resume.cursor.seq == owner.head
                assert reply.data.upserts == owner.sync(grants("red")).upserts

    # Each backend/phase case starts a fresh diagnostic window.
    with mock_patch.dict("projection_kit.observability.logs._recent", clear=True):
        asyncio.run(check())

    phase = failure if failure in ("load", "branch") else "save"
    assert any(
        getattr(entry, "event", None) == "repair.checkpoint_failed"
        and getattr(entry, "error_origin", None) == phase
        for entry in caplog.records
    )


@pytest.mark.parametrize("method", ["_load_view", "_save_view"])
def test_checkpoint_never_masks_writer_loss(method: str) -> None:
    async def check() -> None:
        with closing(Journal(Ticket)) as db:
            owner = Engine(db)
            scope = grants("red")
            owner.apply([edit("a", 1, "open", "red")])
            with mock_patch.object(db, method, side_effect=WriterUnavailable("lost lease")):
                with pytest.raises(WriterUnavailable, match="lost lease"):
                    if method == "_load_view":
                        await restore(owner, scope)
                    else:
                        async for _ in prime(owner, scope, owner.catchup(scope)):
                            pytest.fail("sent a snapshot after losing the writer lease")

    asyncio.run(check())


def test_evicted_scope_and_pending_offer_after_ring_wrap(tmp_path: Path) -> None:
    from projection_kit._recovery.checkpoint import checkpoint
    from projection_kit._recovery.metadata import MAX_VIEWS

    async def check() -> None:
        path = str(tmp_path / "scopes.db")
        scopes = [grants(f"team-{i}") for i in range(MAX_VIEWS + 1)]
        with closing(Journal(Ticket, path, retention=2)) as db:
            owner = Engine(db, capacity=1)
            owner.apply(edit(str(i), 1, "open", scope.reader) for i, scope in enumerate(scopes))
            for scope in scopes:
                await checkpoint(owner, Index.build(scope, owner.sync(scope).upserts), owner.head)
            assert db.db.execute("SELECT count(*) FROM repair_views").fetchone() == (MAX_VIEWS,)

        with closing(Measured(Ticket, path, retention=2)) as journal:
            recovered = Engine(journal, capacity=1)
            assert await restore(recovered, scopes[0]) is None
            scope = scopes[-1]
            key = str(MAX_VIEWS)
            view = await restore(recovered, scope)
            assert view and len(view.branches) == 1
            prefixes = tuple(view.branches)
            # The offered row leaves the grant and then reappears before the reply.
            recovered.apply([edit(key, 2, "private", "other")])
            recovered.apply([edit(key, 3, "changed", scope.reader)])
            assert view.manifest.seq < recovered._ring.floor
            selected = await view.select(prefixes)
            assert selected and selected.root == view.root
            assert (
                Row[Ticket].model_validate_json(selected.payload(key))
                == edit(key, 1, "open", scope.reader).row
            )
            recovered.apply([edit(key, 4, "latest", scope.reader)])
            assert await view.select(prefixes) is None

    asyncio.run(check())
