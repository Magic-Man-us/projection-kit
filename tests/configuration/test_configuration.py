"""Local configuration sources, validated independently of real deployments."""

import asyncio
import os
from inspect import signature
from pathlib import Path
from typing import cast
from unittest.mock import patch

import pytest
from pydantic import BaseModel, ValidationError

from examples.tickets import Fixture, Ticket
from projection_kit import Page, Server, Settings, SQLite, open_projection
from projection_kit.configuration.environment import EnvironmentSettings
from projection_kit.configuration.timing import StreamSettings
from projection_kit.configuration.writer import PollSettings
from projection_kit.ingestion.polling import Poller
from projection_kit.ingestion.scheduling import run_polling
from projection_kit.ingestion.windows import WindowPoller
from projection_kit.publication.engine import Engine
from projection_kit.storage.journal import Journal

pytestmark = pytest.mark.unit


def test_sqlite_default_stays_local_to_the_path() -> None:
    from projection_kit.contracts.wire import MultiRequest, RequestEnvelope
    from projection_kit.documents.models import WriteRequest

    assert SQLite().path == ":memory:"
    with pytest.raises(ValidationError):
        SQLite(path="")
    for contract in (WriteRequest, RequestEnvelope, MultiRequest):
        assert contract.model_fields["request_id"].is_required()
    with pytest.raises(ValidationError, match="request_id"):
        WriteRequest[Ticket].model_validate({"records": [{"key": "one", "value": None}]})


def test_precedence_and_explicit_dotenv(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    Path(".env").write_text(
        "PROJECTION_BACKEND__KIND=sqlite\nPROJECTION_CAPACITY=32\n"
        "PROJECTION_POLLING__INTERVAL=1.5\nHOST_NAME=demo\n"
    )
    with patch.dict(os.environ, {}, clear=True):
        with pytest.raises(ValidationError):
            EnvironmentSettings()
        settings = EnvironmentSettings(_env_file=".env")
        assert settings.capacity == 32 and settings.polling.interval == 1.5
        os.environ["PROJECTION_CAPACITY"] = "64"
        assert EnvironmentSettings(_env_file=".env").capacity == 64
        assert EnvironmentSettings(capacity=128, _env_file=".env").capacity == 128
        assert Settings(backend=SQLite()).capacity == 1024


def test_sql_credentials_and_prefix() -> None:
    env = {
        "APP_BACKEND__KIND": "postgresql",
        "APP_BACKEND__PARTITION": "prod",
        "APP_BACKEND__SNAPSHOT_LIMIT": "3",
        "APP_BACKEND__URL": "postgresql+psycopg://private@db/service",
        "APP_POLLING": '{"interval": 3, "overlap_ms": 123}',
        "APP_POLLING__INTERVAL": "2",
    }
    with patch.dict(os.environ, env, clear=True):
        settings = EnvironmentSettings(_env_prefix="APP_")
        assert isinstance(settings.backend, Server)
        assert settings.backend.snapshot_limit == 3
        assert settings.polling.interval == 2 and settings.polling.overlap_ms == 123
        assert "private" not in repr(settings)
        os.environ["APP_BACKEND__SNAPSHOT_LIMIT"] = "0"
        with pytest.raises(ValidationError) as error:
            EnvironmentSettings(_env_prefix="APP_")
        assert "private" not in str(error.value)


def test_stream_budgets() -> None:
    timing = StreamSettings(retry_initial=0.5, retry_max=1.5)
    assert timing.next_delay(0.5) == 1 and timing.next_delay(1) == 1.5
    with pytest.raises(ValidationError):
        StreamSettings(heartbeat=300, read_timeout=300)
    with pytest.raises(ValidationError):
        StreamSettings(retry_initial=1, retry_max=0.5)
    with pytest.raises(ValidationError):
        StreamSettings(repair_timeout=float("nan"))


def test_custom_credentials_and_secrets_directory(tmp_path: Path) -> None:
    from pydantic import SecretStr

    from examples.configuration import MountedSettings, ServiceSettings

    (tmp_path / "PROJECTION_BACKEND").write_text(
        '{"kind":"postgresql","partition":"file","url":"file-url"}'
    )
    env = {"PROJECTION_STREAM__HEARTBEAT": "4.5", "PROJECTION_BACKEND__URL": "env-url"}
    with patch.dict(os.environ, env, clear=True):
        config = ServiceSettings(_secrets_dir=tmp_path)
        assert isinstance(config.backend, Server)
        assert config.backend.url.get_secret_value() == "env-url"
        assert config.backend.partition == "file" and config.stream.heartbeat == 4.5
        with patch.object(
            MountedSettings,
            "database_url",
            side_effect=[SecretStr("first-secret-url"), SecretStr("second-secret-url")],
        ):
            for expected in ("first-secret-url", "second-secret-url"):
                loaded = MountedSettings(_secrets_dir=tmp_path)
                assert isinstance(loaded.backend, Server)
                assert loaded.backend.url.get_secret_value() == expected
                assert expected not in repr(loaded)
        with patch.object(MountedSettings, "database_url", return_value=SecretStr("mounted")):
            explicit = Server(kind="mysql", partition="override", url=SecretStr("explicit"))
            assert MountedSettings(backend=explicit, _secrets_dir=tmp_path).backend == explicit
        with patch.object(MountedSettings, "database_url", side_effect=OSError):
            with pytest.raises(OSError):
                MountedSettings(_secrets_dir=tmp_path)
        with pytest.raises(ValidationError):
            Settings.model_validate({"backend": {"kind": "sqlite"}, "capacity": "3"})


def test_application_settings_composition() -> None:
    from pydantic_settings import BaseSettings, SettingsConfigDict

    class AppSettings(BaseSettings):
        model_config = SettingsConfigDict(strict=True, env_nested_delimiter="__")
        tickets: Settings
        stream: StreamSettings = StreamSettings()

    env = {
        "TICKETS__BACKEND__KIND": "sqlite",
        "TICKETS__CAPACITY": "2048",
        "STREAM__HEARTBEAT": "2.5",
    }
    with patch.dict(os.environ, env, clear=True):
        app = AppSettings()
        assert app.tickets == Settings(backend=SQLite(), capacity=2048)
        assert app.stream.heartbeat == 2.5


@pytest.mark.parametrize("invalid", [True, 1.5, float("nan")])
def test_direct_writer_limits_match_settings(tmp_path: Path, invalid: object) -> None:
    limit = cast(int, invalid)
    path = tmp_path / "invalid.db"
    with pytest.raises(ValueError):
        with Journal(Ticket, path, retention=limit):
            pass
    assert not path.exists()
    with Journal(Ticket) as journal:
        with pytest.raises(ValueError):
            Engine(journal, capacity=limit)
        with pytest.raises(ValueError):
            Engine(journal, chunk_size=limit)


@pytest.mark.parametrize("invalid", [True, 1.5, float("nan")])
@pytest.mark.parametrize("field", ["overlap_ms", "checkpoint_ms", "reconcile_seconds"])
def test_poll_settings_reject_noninteger_windows(field: str, invalid: object) -> None:
    with pytest.raises(ValidationError, match=field):
        PollSettings.model_validate({field: invalid})


def test_pollers_take_one_validated_policy() -> None:
    assert tuple(signature(Poller).parameters) == ("engine", "source", "settings")
    assert tuple(signature(WindowPoller).parameters) == ("source", "progress", "settings")
    defaults = Settings(backend=SQLite()).polling
    for poller in (Poller, WindowPoller):
        assert signature(poller).parameters["settings"].default == defaults
    with pytest.raises(ValidationError, match="interval"):
        PollSettings(interval=True)


def test_direct_sql_limits_before_connection() -> None:
    from unittest.mock import Mock

    from sqlalchemy.ext.asyncio import AsyncEngine

    from projection_kit.storage.sql import writer

    async def check() -> None:
        db = Mock(spec=AsyncEngine)
        with pytest.raises(ValueError, match="snapshot_limit"):
            async with writer(Ticket, db, "tickets", snapshot_limit=True):
                pytest.fail("invalid limit opened a writer")
        db.connect.assert_not_called()

    asyncio.run(check())


def test_boolean_retry_does_not_hide_source_error() -> None:
    async def scan() -> None:
        raise TimeoutError

    with pytest.raises(ValueError, match="retry delay") as failure:
        asyncio.run(
            run_polling(scan, retry_delay=lambda error, attempt: True if attempt == 1 else None)
        )
    assert isinstance(failure.value.__cause__, TimeoutError)


def test_direct_poller_reuses_managed_writer_settings() -> None:
    settings = Settings(
        backend=SQLite(), polling=PollSettings(interval=0.25, overlap_ms=0, checkpoint_ms=9)
    )
    with Journal(Ticket) as journal:
        engine = Engine(journal)
        job = Poller(engine, Fixture(), settings=settings.polling)
        assert (job.interval, job.overlap_ms, job.checkpoint_ms) == (0.25, 0, 9)
        with pytest.raises(ValueError, match="requires WindowPoller"):
            Poller(engine, Fixture(), settings=PollSettings(reconcile_seconds=60))


def test_invalid_model_never_acquires_or_waits_for_storage(tmp_path: Path) -> None:
    settings = Settings(backend=SQLite(path=str(tmp_path / "unused.db")))

    async def invalid() -> None:
        with pytest.raises(TypeError, match="concrete Pydantic"):
            async with open_projection(BaseModel, settings, wait=True):
                pytest.fail("invalid writer")

    async def busy() -> None:
        async with asyncio.timeout(2), open_projection(Ticket, settings):
            await invalid()

    asyncio.run(invalid())
    assert not list(tmp_path.iterdir())
    asyncio.run(busy())


def test_invalid_source_settings_leave_storage_unopened(tmp_path: Path) -> None:
    settings = Settings(
        backend=SQLite(path=str(tmp_path / "unused.db")),
        polling=PollSettings(reconcile_seconds=60),
    )

    async def check() -> None:
        with pytest.raises(ValueError, match="requires WindowPoller"):
            async with open_projection(Ticket, settings, source=Fixture()):
                pytest.fail("unexpected writer")

    asyncio.run(check())
    assert not list(tmp_path.iterdir())


def test_managed_retry_uses_host_policy_after_startup() -> None:
    async def check() -> None:
        attempts: list[int] = []
        recovered = asyncio.Event()

        class Source(Fixture):
            calls = 0

            async def fetch(self, since: int, until: int, token: str | None) -> Page[Ticket]:
                self.calls += 1
                if self.calls in (2, 3, 5):
                    raise LookupError
                if self.calls == 6:
                    recovered.set()
                return await super().fetch(since, until, token)

        def delay(error: Exception, attempt: int) -> float:
            assert isinstance(error, LookupError)
            attempts.append(attempt)
            return 0.001

        settings = Settings(backend=SQLite(), polling=PollSettings(interval=0.005))
        with pytest.raises(ValueError, match="requires a source"):
            async with open_projection(Ticket, settings, retry_delay=delay):
                pytest.fail("missing source")
        async with asyncio.timeout(3):
            async with open_projection(Ticket, settings, source=Source(), retry_delay=delay):
                await recovered.wait()
        assert attempts == [1, 2, 1]

    asyncio.run(check())


def test_plan_combines_sources_and_rejects_mistakes(tmp_path: Path) -> None:
    from projection_kit.configuration.environment import ProjectionPlan

    path = tmp_path / "projections.yaml"
    path.write_text("""
projections:
  tickets:
    retention: 4000
    indexes: [status]
  users:
    polling: {scan_interval: 900, interval: 2}
  products:
    enabled: false
""")
    with patch.dict(
        os.environ,
        {"PROJECTIONS__USERS__POLLING__INTERVAL": "1.5", "PROJECTIONS__TICKETS__CAPACITY": "16"},
        clear=True,
    ):
        plan = ProjectionPlan.load(path)
        assert set(plan.active) == {"tickets", "users"}
        assert plan.active["users"].polling == PollSettings(interval=1.5, scan_interval=900)
        tickets = plan.active["tickets"]
        assert tickets.indexes == ("status",)
        assert tickets.writer(SQLite()) == Settings(backend=SQLite(), retention=4000, capacity=16)
        with patch.dict(os.environ, {"TEST__PROJECTIONS__USERS__ENABLED": "false"}):
            scoped = ProjectionPlan.load(path, prefix="TEST__")
            assert set(scoped.active) == {"tickets"}
            with pytest.raises(ValueError, match="disabled"):
                scoped.projections["users"].writer(SQLite())
        with pytest.raises(FileNotFoundError):
            ProjectionPlan.load(tmp_path / "absent.yaml")
    for raw in (
        '{"bad-name":{}}',
        '{"ok":{"enabled":"false"}}',
        '{"ok":{"indexes":["a","a"]}}',
        '{"ok":{"retentoin":12}}',
        '{"ok":{"polling":{"scan_interval":0}}}',
    ):
        with (
            patch.dict(os.environ, {"PROJECTIONS": raw}, clear=True),
            pytest.raises(ValidationError),
        ):
            ProjectionPlan()


def test_scan_schedule_skips_continuations_and_retries(monkeypatch: pytest.MonkeyPatch) -> None:
    from types import SimpleNamespace

    from projection_kit.ingestion import polling, scheduling

    clock = [100.0]
    starts = []

    async def sleep(seconds: float) -> None:
        clock[0] += seconds

    class Pages:
        async def fetch(self, since: int, until: int, token: str | None) -> Page[Ticket]:
            starts.append(clock[0])
            if len(starts) == 3:
                raise TimeoutError
            return Page[Ticket](observations=(), next_token="p" if token is None else None)

    async def check() -> None:
        with Journal(Ticket) as journal:
            job = Poller(
                Engine(journal), Pages(), settings=PollSettings(interval=2, scan_interval=60)
            )
            await job.scan()
            with pytest.raises(TimeoutError):
                await job.scan()
            await job.scan()
            assert starts == [100, 102, 160, 162, 164]

    timer = SimpleNamespace(
        monotonic=lambda: clock[0], time=lambda: clock[0], time_ns=lambda: int(clock[0] * 1e9)
    )
    # Pace with monotonic time and cut the source window with wall time.
    monkeypatch.setattr(scheduling, "time", timer)
    monkeypatch.setattr(polling, "time", timer)
    monkeypatch.setattr(scheduling, "asyncio", SimpleNamespace(Lock=asyncio.Lock, sleep=sleep))
    asyncio.run(check())


@pytest.mark.parametrize("from_environment", [False, True])
def test_plan_workspace_registration(tmp_path: Path, from_environment: bool) -> None:
    import httpx

    from projection_kit.configuration.environment import ProjectionPlan
    from projection_kit.configuration.plans import DatasetPlan, DatasetSettings
    from projection_kit.workspace.client import ProjectionClient
    from tests.support.workspace import Selection

    plan_type = ProjectionPlan if from_environment else DatasetPlan
    plan = plan_type(
        projections={
            "tickets": DatasetSettings(indexes=("status",)),
            "users": DatasetSettings(enabled=False),
            "bad": DatasetSettings(indexes=("absent",)),
        }
    )
    client = ProjectionClient(
        "https://example.org/sync",
        directory=tmp_path,
        http_factory=httpx.AsyncClient,
        identity="demo",
        plan=plan,
    )
    query = Selection(team="ci")
    for invalid in ("id", ("owner..id",), (123,), ("status", "status")):
        with pytest.raises(ValueError):
            DatasetSettings.model_validate({"indexes": invalid})
    for name in ("unknown", "users", "bad"):
        with pytest.raises(ValueError):
            client.subscribe(name, Ticket, query)
    with pytest.raises(ValueError, match="indexes"):
        client.subscribe("tickets", Ticket, query, indexes=("status",))
    client.subscribe("tickets", Ticket, query)
    assert not list(tmp_path.iterdir())


def test_plan_limits_sql_snapshots_per_writer(tmp_path: Path) -> None:
    from projection_kit.configuration.environment import ProjectionPlan
    from projection_kit.configuration.plans import DatasetSettings

    path = tmp_path / "projections.yaml"
    path.write_text("projections:\n  tickets: {snapshot_limit: 2}\n  users: {}\n")
    server = Server.model_validate(
        {
            "kind": "postgresql",
            "url": "postgresql+psycopg://localhost/demo",
            "partition": "demo",
            "snapshot_limit": 3,
        }
    )
    with patch.dict(os.environ, {"PROJECTIONS__USERS__SNAPSHOT_LIMIT": "1"}, clear=True):
        plan = ProjectionPlan.load(path)
    for name, expected in (("tickets", 2), ("users", 1)):
        backend = plan.active[name].writer(server).backend
        assert isinstance(backend, Server) and backend.snapshot_limit == expected
    assert server.snapshot_limit == 3
    assert DatasetSettings().writer(server).backend == server
    assert DatasetSettings(snapshot_limit=4).writer(server).backend == server
    with pytest.raises(ValueError, match="snapshot_limit"):
        plan.active["users"].writer(SQLite())
    for invalid in (True, 0, -1, 1.5):
        with pytest.raises(ValidationError):
            DatasetSettings.model_validate({"snapshot_limit": invalid})


def test_planned_index_can_use_a_host_narrowed_field(tmp_path: Path) -> None:
    import httpx
    from pydantic import BaseModel

    from projection_kit.configuration.environment import ProjectionPlan
    from projection_kit.configuration.plans import DatasetSettings
    from projection_kit.workspace.client import ProjectionClient
    from tests.support.workspace import Selection

    class Item(BaseModel):
        fields: dict[str, str | int]

    plan = ProjectionPlan(
        projections={
            "items": DatasetSettings(indexes=("fields.rank",)),
            "invalid": DatasetSettings(indexes=("fields",)),
        }
    )
    client = ProjectionClient(
        "https://example.org/sync",
        directory=tmp_path,
        identity="a",
        http_factory=httpx.AsyncClient,
        plan=plan,
    )
    with pytest.raises(ValueError, match="scalar"):
        client.subscribe("invalid", Item, Selection(team="ci"))
    client.subscribe("items", Item, Selection(team="ci"))
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("seconds", [True, -1.0, float("inf"), float("nan")])
def test_readiness_validates_deadline(tmp_path: Path, seconds: float) -> None:
    from tests.support.workspace import session

    client = session("https://example.org", tmp_path)
    with pytest.raises(ValueError, match="seconds"):
        asyncio.run(client.wait_until_ready(seconds))


def test_plan_cannot_change_after_validation() -> None:
    from typing import cast

    from projection_kit.configuration.plans import DatasetPlan, DatasetSettings
    from projection_kit.contracts.wire import MAX_SUBSCRIPTIONS

    source = {"valid": DatasetSettings()}
    plan = DatasetPlan(projections=source)
    source.update({f"more{i}": DatasetSettings() for i in range(MAX_SUBSCRIPTIONS)})
    with pytest.raises(TypeError):
        cast(dict[str, DatasetSettings], plan.projections)["???"] = DatasetSettings()
    with pytest.raises(ValidationError):
        DatasetPlan(projections=source)
    assert DatasetPlan.model_validate_json(plan.model_dump_json()) == plan
    assert DatasetPlan.model_validate(plan.model_dump()) == plan
    assert list(plan.active) == ["valid"]


@pytest.mark.parametrize("field", ["overlap_ms", "checkpoint_ms", "reconcile_seconds"])
def test_poll_limits_at_configuration_boundary(field: str) -> None:
    with pytest.raises(ValidationError):
        PollSettings.model_validate({field: 10**25})
