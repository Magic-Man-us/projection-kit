"""Manage a workspace stream and serve local queries from its replicas."""

from .client import LocalRepository, ProjectionClient
from .subscriptions import WorkspaceIdentity

__all__ = ["LocalRepository", "ProjectionClient", "WorkspaceIdentity"]
