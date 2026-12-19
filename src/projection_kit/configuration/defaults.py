"""Defaults and strict limits for direct constructors and managed writers."""

from math import isfinite

__all__: tuple[str, ...] = ()

POLL_SECONDS = 1.0
OVERLAP_SECONDS = 5
CHECKPOINT_SECONDS = 60
CAPACITY = 1024
RETENTION = 20_000
CHUNK_SIZE = 100
LOOKUP_BATCH_SIZE = 500
SNAPSHOT_LIMIT = 8
SNAPSHOT_BYTES = 256 * 1024 * 1024
OWNER_RETRY_SECONDS = 0.25


def positive_int(name: str, value: int) -> None:
    """Match the strict PositiveInt fields on Settings before acquiring resources."""
    if type(value) is not int or value <= 0:
        raise ValueError(f"{name} must be a positive integer")


def valid_duration(value: float) -> bool:
    """Accept integer and fractional durations, excluding flags and nonfinite waits."""
    return not isinstance(value, bool) and isfinite(value) and value > 0
