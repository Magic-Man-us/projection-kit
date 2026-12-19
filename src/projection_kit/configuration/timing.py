"""Shared transport policy. The consuming application supplies both endpoints."""

from typing import Self

from pydantic import Field, model_validator

from ..contracts.models import Contract

__all__ = ["StreamSettings"]


class StreamSettings(Contract):
    """Set stream timing in seconds for the server and workspace.

    Args:
        heartbeat: Server idle interval and multiplex grant timeout (default 15).
        send_timeout: Maximum seconds for one server transport send (default 30).
        read_timeout: Workspace stream idle timeout, greater than the heartbeat.
        repair_timeout: Total workspace repair reply budget (default 5).
        retry_initial: Delay after the first recoverable stream failure (default 0.25).
        retry_max: Cap for doubled reconnect delays (default 15).

    Raises:
        ValueError: Durations must be positive, finite and mutually consistent.
    """

    heartbeat: float = Field(default=15, gt=0, le=300)
    send_timeout: float = Field(default=30, gt=0, allow_inf_nan=False)
    read_timeout: float = Field(default=330, gt=0, allow_inf_nan=False)
    repair_timeout: float = Field(default=5, gt=0, allow_inf_nan=False)
    retry_initial: float = Field(default=0.25, gt=0, allow_inf_nan=False)
    retry_max: float = Field(default=15, gt=0, allow_inf_nan=False)

    @model_validator(mode="after")
    def _check_intervals(self) -> Self:
        """Reject budgets that disconnect idle streams or shorten a retry.

        Returns:
            The timing policy with the supplied timeout and retry budgets.

        Raises:
            ValueError: The read timeout does not exceed the heartbeat or retry_max is below
                retry_initial.
        """
        if self.read_timeout <= self.heartbeat:
            raise ValueError("read_timeout must exceed heartbeat")
        if self.retry_max < self.retry_initial:
            raise ValueError("retry_max must cover retry_initial")
        return self

    def next_delay(self, current: float) -> float:
        """Double the previous delay in seconds up to the configured cap.

        Args:
            current: Most recent retry delay in seconds.

        Returns:
            Delay in seconds for the next retry, capped at retry_max.
        """
        return min(current * 2, self.retry_max)


def require_timing(timing: StreamSettings) -> StreamSettings:
    if not isinstance(timing, StreamSettings):
        raise TypeError("timing must be a StreamSettings instance")
    return timing


DEFAULT_STREAM = StreamSettings()
