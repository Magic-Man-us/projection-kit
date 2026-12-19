"""Provider-independent resume and membership checks."""

import asyncio
from datetime import timedelta
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from projection_kit.configuration.writer import PollSettings
from projection_kit.contracts.errors import PaginationError
from projection_kit.ingestion import scheduling, windows
from projection_kit.ingestion.scheduling import _PollingJob
from projection_kit.ingestion.windows import Phase, Progress, WindowPage, WindowPoller
from tests.support.windows import NOW, Source

pytestmark = pytest.mark.unit


def test_running_joins_backfill_before_leaving_context() -> None:
    async def check() -> None:
        started = asyncio.Event()
        stopped = asyncio.Event()

        class Waiting(Source):
            async def persist(self, rows: list[str], progress: Progress | None) -> None:
                started.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    stopped.set()

        source = Waiting()
        source.pages = [WindowPage(["ticket"])]
        start = Progress(phase=Phase.BACKFILL, watermark=NOW)
        worker = WindowPoller(source, start)
        async with asyncio.timeout(2):
            async with worker.running():
                await started.wait()
                assert not stopped.is_set()
            assert stopped.is_set() and worker.progress == start

    asyncio.run(check())


def test_concurrent_steps_preserve_saved_watermark() -> None:
    async def check() -> None:
        source = Source()
        source.pages = [WindowPage([]), WindowPage([])]
        start = Progress(phase=Phase.LIVE, watermark=NOW)
        job = WindowPoller(source, start, settings=PollSettings(interval=0.001, checkpoint_ms=0))
        later = NOW + timedelta(seconds=2)
        await asyncio.gather(job.step(later), job.step(NOW + timedelta(seconds=1)))
        assert job.progress.watermark == later
        assert source.saved == job.progress
        assert len(source.calls) == 1

    asyncio.run(check())


def test_concurrent_sweeps_only_fetch_completed_inventory_once() -> None:
    async def check() -> None:
        source = Source()
        source.pages = [WindowPage(["present", "missing"])]
        job = WindowPoller(source, Progress(phase=Phase.LIVE, watermark=NOW))
        job.next_sweep = 0
        await asyncio.gather(job.reconcile_step(), job.reconcile_step())
        assert source.calls == [(None, None, None)]

    asyncio.run(check())


def test_restart_and_repeated_cursor() -> None:
    async def check() -> None:
        source = Source()
        start = Progress(phase=Phase.BACKFILL, watermark=NOW)
        job = WindowPoller(source, start)
        source.pages = [WindowPage(["a"], "x")] * 3 + [
            WindowPage([], "y"),
            WindowPage([], "x"),
            WindowPage([]),
            WindowPage([]),
        ]
        later = NOW + timedelta(minutes=1)
        source.fail = True
        with pytest.raises(TimeoutError):
            await job.step(later)
        assert job.progress == start
        source.fail = False
        await job.step(later)
        assert source.saved
        job = WindowPoller(source, Progress.model_validate_json(source.saved.model_dump_json()))
        with pytest.raises(PaginationError):
            await job.step(later)
        await job.step(later)
        with pytest.raises(PaginationError):
            await job.step(later)
        assert job.progress.cursor == "y"
        await job.step(later)
        assert job.progress.phase == Phase.CATCHUP
        assert source.calls[5] == (None, NOW, "y")
        await job.step(later)
        assert source.calls[-1] == (NOW - timedelta(seconds=5), later, None)
        assert source.saved == Progress(phase=Phase.LIVE, watermark=later)
        await job.step(NOW)
        assert len(source.calls) == 7

    asyncio.run(check())


def test_sweep_verifies_only_absent_keys_and_retries_failed_confirmation() -> None:
    async def check() -> None:
        source = Source()
        job = WindowPoller(source, Progress(phase=Phase.LIVE, watermark=NOW))
        job.next_sweep = 0
        source.pages = [WindowPage([], "a"), WindowPage([], "a"), WindowPage(["present"])]
        await job.reconcile_step()
        with pytest.raises(PaginationError):
            await job.reconcile_step()
        await job.reconcile_step()
        source.fail = True
        with pytest.raises(TimeoutError):
            await job.reconcile_step()
        source.fail = False
        await job.reconcile_step()
        await job.reconcile_step()
        assert source.verified == ["missing"]

    asyncio.run(check())


def test_invalid_resume() -> None:
    with pytest.raises(ValidationError):
        Progress(phase=Phase.LIVE, watermark=NOW, cursor="orphan")
    with pytest.raises(ValidationError):
        Progress(phase=Phase.LIVE, watermark=NOW, since=NOW)
    with pytest.raises(ValidationError):
        Progress(phase=Phase.BACKFILL, watermark=NOW, since=NOW, until=NOW, cursor="x")


@pytest.mark.parametrize("phase", [Phase.CATCHUP, Phase.LIVE])
def test_update_continuation_requires_saved_lower_bound(phase: Phase) -> None:
    until = NOW + timedelta(seconds=10)
    with pytest.raises(ValidationError, match="since"):
        Progress(phase=phase, watermark=NOW, until=until, cursor="first")
    with pytest.raises(ValidationError, match="since"):
        Progress(phase=phase, watermark=NOW, since=None, until=until, cursor="first")


@pytest.mark.parametrize("phase", [Phase.CATCHUP, Phase.LIVE])
def test_restart_freezes_bounds_and_throttles_single_page_checkpoints(phase: Phase) -> None:
    async def check() -> None:
        source = Source()
        source.pages = [WindowPage(["first"], "next"), WindowPage(["second"]), WindowPage([])]
        start = Progress(phase=phase, watermark=NOW)
        until = NOW + timedelta(seconds=10)
        later = until + timedelta(seconds=20)
        job = WindowPoller(source, start)
        await job.step(until)
        assert source.saved
        resumed = WindowPoller(
            source,
            Progress.model_validate(source.saved.model_dump(mode="json")),
            settings=PollSettings(overlap_ms=30_000),
        )
        await resumed.step(later)
        assert source.calls[1] == (NOW - timedelta(seconds=5), until, "next")
        assert source.saved == Progress(phase=Phase.LIVE, watermark=until)
        await resumed.step(later)
        assert source.calls[2] == (until - timedelta(seconds=30), later, None)
        assert resumed.progress.watermark == later
        assert source.saved.watermark == until

    asyncio.run(check())


def test_blank_continuation_never_reaches_storage() -> None:
    async def check() -> None:
        source = Source()
        start = Progress(phase=Phase.BACKFILL, watermark=NOW)
        job = WindowPoller(source, start)
        source.pages = [WindowPage(["a"], " \t"), WindowPage(["a"], " page ")]
        with pytest.raises(PaginationError):
            await job.step(NOW)
        assert job.progress == start and source.saved is None
        await job.step(NOW)
        assert job.progress.cursor == " page "
        with pytest.raises(ValidationError):
            Progress(phase=Phase.BACKFILL, watermark=NOW, until=NOW, cursor="  ")

    asyncio.run(check())


def test_window_defaults_and_explicit_units(clock: list[float]) -> None:
    source = Source()
    start = Progress(phase=Phase.BACKFILL, watermark=NOW)
    job = WindowPoller(source, start)
    assert job.interval == 1
    assert job.overlap == timedelta(seconds=5)
    assert job.checkpoint_seconds == 60
    assert job.next_sweep == clock[0] + 86_400

    policy = PollSettings(interval=0.5, overlap_ms=0, checkpoint_ms=250, reconcile_seconds=30)
    custom = WindowPoller(source, start, settings=policy)
    assert custom.interval == 0.5
    assert custom.overlap == timedelta(0)
    assert custom.checkpoint_seconds == 0.25
    assert custom.next_sweep == clock[0] + 30


@pytest.mark.parametrize("checkpoint_ms", [0, 500])
def test_window_checkpoint_cadence(checkpoint_ms: int) -> None:
    async def check() -> None:
        source = Source()
        source.pages = [WindowPage([]) for _ in range(3)]
        start = Progress(phase=Phase.LIVE, watermark=NOW)
        policy = PollSettings(interval=0.25, checkpoint_ms=checkpoint_ms)
        job = WindowPoller(source, start, settings=policy)
        for second in range(1, 4):
            await job.step(NOW + timedelta(seconds=second))
            if checkpoint_ms and second < 3:
                assert source.saved is None
            else:
                assert source.saved == job.progress

    asyncio.run(check())


@pytest.fixture(autouse=True)
def clock(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    clock = [100.0]

    async def sleep(delay: float) -> None:
        clock[0] += delay
        await asyncio.sleep(0)

    for module in (scheduling, windows):
        monkeypatch.setattr(module, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    monkeypatch.setattr(
        scheduling, "asyncio", SimpleNamespace(**(vars(asyncio) | {"sleep": sleep}))
    )
    return clock


def test_stale_cutoffs_do_not_reserve_request_or_window_time(clock: list[float]) -> None:
    async def check() -> None:
        source = Source()
        source.pages = [WindowPage([]), WindowPage(["present", "missing"])]
        job = WindowPoller(
            source,
            Progress(phase=Phase.LIVE, watermark=NOW),
            settings=PollSettings(interval=2, scan_interval=900),
        )
        cutoff = NOW + timedelta(seconds=1)
        await job.step(cutoff)
        completed = clock[0]
        await job.step(NOW)
        await job.step(cutoff)
        assert clock[0] == completed
        job.next_sweep = 0
        await job.reconcile_step()
        assert clock[0] == completed + 2
        assert len(source.calls) == 2 and source.calls[-1] == (None, None, None)

    asyncio.run(check())


def test_live_schedule_does_not_delay_backfill_or_pages(clock: list[float]) -> None:
    async def check() -> None:
        source = Source()
        source.pages = [
            WindowPage([]),
            WindowPage([]),
            WindowPage([], "more"),
            WindowPage([]),
            WindowPage([]),
        ]
        policy = PollSettings(
            interval=2, scan_interval=60, checkpoint_ms=0, overlap_ms=250, reconcile_seconds=450
        )
        job = WindowPoller(source, Progress(phase=Phase.BACKFILL, watermark=NOW), settings=policy)
        for expected in (100, 102, 162, 164, 222):
            await job.scan()
            assert clock[0] == expected
        assert job.overlap == timedelta(milliseconds=250)
        assert source.saved == job.progress

    asyncio.run(check())


@pytest.mark.parametrize("invalid", [True, 0, -1, float("inf"), float("nan")])
def test_direct_job_validates_scan_interval(invalid: float) -> None:
    class Job(_PollingJob):
        async def scan(self) -> int:
            return 0

    with pytest.raises(ValueError):
        Job("sample", 1, invalid)


def test_resumed_window_uses_first_local_page_as_schedule_anchor(clock: list[float]) -> None:
    async def check() -> None:
        source = Source()
        source.pages = [WindowPage([], "end"), WindowPage([]), WindowPage([])]
        progress = Progress(
            phase=Phase.LIVE,
            watermark=NOW,
            since=NOW,
            until=NOW + timedelta(seconds=1),
            cursor="saved",
        )
        job = WindowPoller(source, progress, settings=PollSettings(interval=2, scan_interval=60))
        for expected in (100, 102, 160):
            await job.scan()
            assert clock[0] == expected

    asyncio.run(check())


def test_sweep_and_verification_share_request_spacing(clock: list[float]) -> None:
    async def check() -> None:
        source = Source()
        source.pages = [WindowPage([]), WindowPage(["present"]), WindowPage([]), WindowPage([])]
        job = WindowPoller(
            source,
            Progress(phase=Phase.LIVE, watermark=NOW),
            settings=PollSettings(interval=2, scan_interval=10),
        )
        job.next_sweep = 0
        await job.scan()
        assert clock[0] == 102
        await job.scan()
        assert clock[0] == 112 and source.verified == ["missing"]
        await job.scan()
        assert clock[0] == 120

    asyncio.run(check())


def test_windows_use_elapsed_time_across_dst() -> None:
    from datetime import UTC, datetime
    from zoneinfo import ZoneInfo

    async def check() -> None:
        zone = ZoneInfo("America/New_York")
        spring = datetime(2026, 3, 8, 3, tzinfo=zone)
        fall = datetime(2026, 11, 1, 1, 45, tzinfo=zone)
        for mark, cutoff in (
            (spring, spring + timedelta(seconds=10)),
            (fall, fall.replace(minute=15, fold=1)),
            (fall.replace(fold=1), fall.replace(minute=46, fold=1)),
        ):
            source = Source()
            source.pages = [WindowPage([], "next"), WindowPage([])]
            job = WindowPoller(source, Progress(phase=Phase.LIVE, watermark=mark))
            await job.step(cutoff)
            assert source.saved
            resumed = Progress.model_validate_json(source.saved.model_dump_json())
            await WindowPoller(source, resumed).step()
            lower = mark.astimezone(UTC) - timedelta(seconds=5)
            upper = cutoff.astimezone(UTC)
            assert source.calls == [(lower, upper, None), (lower, upper, "next")]
            assert source.saved.watermark == upper
        with pytest.raises(ValueError, match="timezone"):
            await job.step(datetime(2026, 1, 1))

    asyncio.run(check())


def test_overlap_stops_at_earliest_utc_instant() -> None:
    from datetime import UTC, datetime

    source = Source()
    source.pages = [WindowPage([])]
    earliest = datetime.min.replace(tzinfo=UTC)
    start = Progress(phase=Phase.LIVE, watermark=earliest + timedelta(seconds=1))
    asyncio.run(WindowPoller(source, start, settings=PollSettings(overlap_ms=5000)).step(NOW))
    assert source.calls == [(earliest, NOW, None)]


@pytest.mark.parametrize("verify", [False, True])
def test_retry_failed_sweep_before_next_live_window(clock: list[float], verify: bool) -> None:
    async def check() -> None:
        source = Source()
        source.pages = (
            [WindowPage(["present"]), WindowPage([])]
            if verify
            else [WindowPage([]), WindowPage(["present"]), WindowPage(["present"])]
        )
        job = WindowPoller(
            source,
            Progress(phase=Phase.LIVE, watermark=NOW),
            settings=PollSettings(interval=2, scan_interval=900),
        )
        job.next_sweep = 0
        if verify:
            await job.reconcile_step()
        with pytest.MonkeyPatch.context() as patcher:

            async def fail(*args: object) -> None:
                raise TimeoutError

            if verify:
                patcher.setattr(source, "verify", fail)
            else:
                persist = source.persist

                async def fail_inventory(rows: list[str], progress: Progress | None) -> None:
                    if rows:
                        raise TimeoutError
                    await persist(rows, progress)

                patcher.setattr(source, "persist", fail_inventory)
            with pytest.raises(TimeoutError):
                await job.scan()
        failed_at = clock[0]
        progress = job.progress
        await job.scan()
        assert clock[0] == failed_at + 2
        assert job.progress == progress
        if verify:
            assert source.verified == ["missing"]
        else:
            assert source.calls[-1] == (None, None, None)

    asyncio.run(check())
