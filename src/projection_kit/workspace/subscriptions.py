"""Stable replica identities and per-channel readiness for a workspace."""

import asyncio
import json
from collections.abc import Callable
from contextlib import ExitStack
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, JsonValue, field_validator

from ..configuration.writer import PollSettings
from ..contracts.catalog import Catalog, IndexPaths
from ..contracts.identity import identity_hash
from ..contracts.models import Contract, Key
from ..query.compiler import index_plan
from ..replica.group import Destination

type Status = Literal["connecting", "ready", "offline", "denied", "failed", "closed"]
TERMINAL = frozenset({"closed", "failed", "denied"})


class WorkspaceIdentity(Contract):
    """Partition local data across hosts, users and contract changes.

    Args:
        environment: Deployment name such as production or sandbox.
        tenant: Organization or account owning the subscription.
        principal: Stable authenticated user or service ID. Keep credentials separate.
        policy_version: Change when permissions change.
        schema_version: Change when stored data becomes incompatible.
    """

    environment: Key
    tenant: Key
    principal: Key
    policy_version: Key
    schema_version: Key

    @field_validator("*")
    @classmethod
    def nonblank(cls, value: str) -> str:
        """Reject whitespace-only identity components.

        Args:
            value: Identity component to preserve exactly as supplied.

        Returns:
            The original component, including any surrounding whitespace.

        Raises:
            ValueError: The component contains only whitespace.
        """
        if not value.strip():
            raise ValueError("identity components cannot be blank")
        return value


# The model module is part of the existing on-disk key. Keep the original names
# for kit-defined payloads without importing optional packages or rewriting types.
_MODEL_MODULES = {
    "projection_kit.configuration.environment": "projection_kit.environment",
    "projection_kit.configuration.plans": "projection_kit.plans",
    "projection_kit.configuration.timing": "projection_kit.timing",
    "projection_kit.configuration.writer": "projection_kit.backend",
    "projection_kit.contracts.catalog": "projection_kit.catalog",
    "projection_kit.contracts.models": "projection_kit.models",
    "projection_kit.contracts.wire": "projection_kit.wire",
    "projection_kit.documents.models": "projection_kit.documents",
    "projection_kit.emissions.delivery": "projection_kit.emissions",
    "projection_kit.emissions.events": "projection_kit.emissions",
    "projection_kit.ingestion.feed": "projection_kit.ingestion",
    "projection_kit.ingestion.windows": "projection_kit.windows",
    "projection_kit.publication.snapshots": "projection_kit.engine",
    "projection_kit.query.models": "projection_kit.query",
    "projection_kit.transport.write_api": "projection_kit.write_api",
    "projection_kit.workspace.subscriptions": "projection_kit.workspace",
}


def replica_path(
    directory: Path,
    url: str,
    identity: str | dict[str, object],
    name: str,
    model: type[BaseModel],
    selection: JsonValue,
) -> str:
    """Reopen the same file for the same scope, row model and frozen selection."""
    module = _MODEL_MODULES.get(model.__module__, model.__module__)
    if model is PollSettings:
        module = "projection_kit.polling"
    key = json.dumps([url, identity, name, module, model.__qualname__, selection], sort_keys=True)
    return str(directory / (identity_hash(key) + ".sqlite3"))


@dataclass
class Channel:
    """Track confirmation separately for each subscription on the shared stream."""

    path: str
    model: type[BaseModel]
    open: Callable[[ExitStack], Destination]
    indexes: IndexPaths
    configure: Callable[[dict[str, str]], None]
    status: Status = "connecting"
    catalog: Catalog | None = None
    seq: int | None = None
    interruptions: int = 0
    changed: asyncio.Event = field(default_factory=asyncio.Event)

    def index_plan(self, catalog: Catalog) -> dict[str, str] | None:
        """Reuse the prior plan only when a confirmed catalog survives reconnect."""
        if self.catalog == catalog:
            return None
        catalog.validate_model(self.model)
        return index_plan(catalog, self.indexes)

    def transition(self, status: Status) -> bool:
        """Invalidate old reads before waking watchers, even for same-sequence repairs."""
        if self.status == "closed" or (self.status == status and status != "ready"):
            return False
        if self.status == "ready" and status != "ready":
            self.interruptions += 1
        self.status = status
        if status in TERMINAL or status == "connecting":
            self.catalog = None
            self.seq = None
        self.changed.set()
        self.changed = asyncio.Event()
        return True
