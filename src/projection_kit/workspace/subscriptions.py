"""Stable replica identities and per-channel readiness for a workspace."""

import asyncio
import json
from collections.abc import Callable
from contextlib import ExitStack
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, JsonValue, field_validator

from ..contracts.catalog import Catalog, IndexPaths
from ..contracts.identity import identity_hash
from ..contracts.models import Contract, Key
from ..query.compiler import index_plan
from ..replica.group import BoundReplica

__all__ = ["WorkspaceIdentity"]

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
    def _nonblank(cls, value: str) -> str:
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


def replica_path(
    directory: Path,
    url: str,
    identity: str | dict[str, object],
    name: str,
    model: type[BaseModel],
    selection: JsonValue,
) -> str:
    """Reopen the same file for the same scope, row model and frozen selection."""
    key = json.dumps(
        [url, identity, name, model.__module__, model.__qualname__, selection],
        sort_keys=True,
    )
    return str(directory / (identity_hash(key) + ".sqlite3"))


@dataclass
class Channel:
    """Track confirmation separately for each subscription on the shared stream."""

    path: str
    model: type[BaseModel]
    open: Callable[[ExitStack], BoundReplica]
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
