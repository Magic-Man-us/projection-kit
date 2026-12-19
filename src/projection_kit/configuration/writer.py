"""Storage choices and writer settings shared by embedded and server deployments."""

from datetime import timedelta
from typing import Annotated, Literal

from pydantic import Field, NonNegativeInt, PositiveInt, SecretStr

from ..contracts.models import Contract, Key
from . import defaults

__all__ = ["PollSettings"]


_MAX_SECONDS = timedelta.max // timedelta(seconds=1)
_MAX_MILLISECONDS = timedelta.max // timedelta(milliseconds=1)


class PollSettings(Contract):
    """Control incremental scans and how much work a restart may repeat.

    Args:
        interval: Minimum seconds between request starts, including page fetches.
        scan_interval: Minimum seconds between window starts after success.
            Omit to use request spacing alone. Continuations and retries do not wait for this schedule.
        reconcile_seconds: Seconds between membership sweeps for WindowPoller only.
            Omit for daily sweeps. Incremental sources do not support sweeps.
        overlap_ms: Milliseconds to reread before the last completed window to
            catch late updates. Duplicate revisions are safe to replay.
        checkpoint_ms: Minimum elapsed window time in milliseconds between routine
            checkpoints. First and paginated windows also checkpoint on completion.
    """

    interval: float = Field(default=defaults.POLL_SECONDS, gt=0, allow_inf_nan=False)
    scan_interval: float | None = Field(default=None, gt=0, allow_inf_nan=False)
    reconcile_seconds: PositiveInt | None = Field(default=None, le=_MAX_SECONDS)
    overlap_ms: NonNegativeInt = Field(
        default=defaults.OVERLAP_SECONDS * 1000, le=_MAX_MILLISECONDS
    )
    checkpoint_ms: NonNegativeInt = Field(
        default=defaults.CHECKPOINT_SECONDS * 1000, le=_MAX_MILLISECONDS
    )

    def _validate_incremental(self) -> None:
        """Check source compatibility before acquiring storage or using a direct poller."""
        if self.reconcile_seconds is not None:
            raise ValueError("reconcile_seconds requires WindowPoller")


DEFAULT_POLLING = PollSettings()


class SQLite(Contract):
    """Store one projection in SQLite on the writer host.

    Args:
        kind: Backend discriminator. Leave at "sqlite".
        path: Database filename to reopen across restarts. The default ":memory:"
            discards all rows and replay history when the context exits.
    """

    kind: Literal["sqlite"] = "sqlite"
    path: Key = ":memory:"


class Server(Contract):
    """Keep a projection and its replay history in a shared SQL database.

    Args:
        kind: "postgresql" or "mysql", matching the URL driver.
        url: Direct writer URL using postgresql+psycopg or mysql+asyncmy.
        partition: Stable name isolating this dataset and its writer lock.
        ca_file: Optional path to a CA bundle for server verification. Omit to use driver defaults.
        snapshot_limit: Maximum concurrent SQL snapshot builds per writer (default 8).
        snapshot_bytes: Maximum bytes per temporary snapshot file (default 256 MiB).
            At most snapshot_limit + 1 files can coexist per writer.
    """

    kind: Literal["postgresql", "mysql"]
    url: SecretStr
    partition: Key
    ca_file: Key | None = None
    snapshot_limit: PositiveInt = defaults.SNAPSHOT_LIMIT
    snapshot_bytes: PositiveInt = defaults.SNAPSHOT_BYTES


class _WriterOptions(Contract):
    """Writer controls that may safely be shared separately from storage credentials."""

    polling: PollSettings = DEFAULT_POLLING
    capacity: PositiveInt = defaults.CAPACITY
    retention: PositiveInt = defaults.RETENTION
    chunk_size: PositiveInt = defaults.CHUNK_SIZE


class Settings(_WriterOptions):
    """Configure storage, polling and replay for one open_projection context.

    Args:
        backend: SQLite for local storage or Server for a shared database.
        polling: Request spacing and window policy for a supplied source.
            Defaults to PollSettings with a one-second minimum request interval.
        capacity: Recent changes held in memory for fast replay (default 1,024).
        retention: Journal history in changes (default 20,000). Pruning history
            leaves current rows intact. Older readers may need a snapshot.
        chunk_size: Maximum rows per snapshot chunk (default 100).
    """

    backend: Annotated[SQLite | Server, Field(discriminator="kind")]
