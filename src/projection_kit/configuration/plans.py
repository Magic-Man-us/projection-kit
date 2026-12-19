"""Validated dataset policies for publishers and workspaces, independent of settings sources."""

from collections.abc import Mapping
from types import MappingProxyType
from typing import TYPE_CHECKING

from pydantic import Field, PositiveInt, field_serializer, field_validator

from ..contracts.catalog import IndexPaths
from ..contracts.models import Contract
from ..contracts.wire import MAX_SUBSCRIPTIONS, validate_channel_name
from .writer import Server, Settings, SQLite, _WriterOptions

__all__ = ["DatasetPlan", "DatasetSettings"]


class DatasetSettings(_WriterOptions):
    """Declare one dataset without embedding provider or storage credentials.

    Args:
        enabled: Include this dataset in the active plan. Defaults to True.
        snapshot_limit: Optional concurrent SQL snapshot cap for this dataset.
            The host server limit remains the upper bound. Omit for SQLite.
        indexes: Serialized paths or LocalIndex definitions for the workspace replica.
        polling: Request spacing, scan cadence, overlap and checkpoint policy.
        capacity: Number of recent changes retained in memory.
        retention: Number of changes kept in the durable journal.
        chunk_size: Maximum rows per snapshot chunk.
    """

    enabled: bool = True
    snapshot_limit: PositiveInt | None = None
    indexes: IndexPaths = ()

    def writer(self, backend: SQLite | Server) -> Settings:
        """Bind a host-owned backend to the configured writer limits and polling policy.

        Args:
            backend: Private storage configuration for this dataset alone.

        Returns:
            Validated writer settings. For SQL the lower of the dataset and host snapshot
            limits applies.

        Raises:
            ValueError: The dataset is disabled or a SQL limit was supplied for SQLite.
        """
        if not self.enabled:
            raise ValueError("dataset is disabled")
        if self.snapshot_limit is not None:
            if isinstance(backend, SQLite):
                raise ValueError("snapshot_limit requires a SQL server backend")
            backend = backend.model_copy(
                update={"snapshot_limit": min(self.snapshot_limit, backend.snapshot_limit)}
            )
        return Settings(
            backend=backend,
            polling=self.polling,
            capacity=self.capacity,
            retention=self.retention,
            chunk_size=self.chunk_size,
        )


class DatasetPlan(Contract):
    """Validate application-supplied datasets without reading files or environment variables.

    Args:
        projections: Nonempty mapping of lowercase channel names to dataset settings.
            Disabled datasets remain in the plan but are excluded from active subscriptions.

    Raises:
        ValidationError: Invalid dataset names, settings or number of enabled channels.
    """

    # Settings inspects the concrete input type to decode nested environment
    # values. Freeze the validated dictionary only after source resolution.
    if TYPE_CHECKING:
        projections: Mapping[str, DatasetSettings]
    else:
        projections: dict[str, DatasetSettings] = Field(min_length=1)

    @field_validator("projections")
    @classmethod
    def _validate_names(cls, value: Mapping[str, DatasetSettings]) -> Mapping[str, DatasetSettings]:
        """Use the same names and active subscription limit as the sync protocol.

        Args:
            value: Dataset settings keyed by the proposed channel names.

        Returns:
            The dataset mapping with its original names and order.

        Raises:
            ValueError: A name violates the naming rules or too many projections are enabled.
        """
        for name in value:
            validate_channel_name(name)
            if name != name.lower() or "__" in name:
                raise ValueError("use lowercase dataset names without double underscores")
        if sum(item.enabled for item in value.values()) > MAX_SUBSCRIPTIONS:
            raise ValueError("too many active projections")
        return MappingProxyType(dict(value))

    @field_serializer("projections")
    def _serialize_projections(
        self, value: Mapping[str, DatasetSettings]
    ) -> dict[str, DatasetSettings]:
        return dict(value)

    @property
    def active(self) -> dict[str, DatasetSettings]:
        """Return enabled datasets in declaration order for host and workspace startup."""
        return {name: item for name, item in self.projections.items() if item.enabled}
