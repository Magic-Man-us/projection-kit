"""Publish with open_projection, Page, Observation and Row. Read with a Scope.

Use projection_kit.workspace.client for subscriptions and projection_kit.query.models for views.
"""

import logging

from .configuration.writer import Server, Settings, SQLite
from .contracts.errors import ProjectionError
from .contracts.models import Observation, Page, Row, Scope
from .publication.backend import open_projection
from .publication.live import Projection

__all__ = [
    "Observation",
    "Page",
    "Projection",
    "ProjectionError",
    "Row",
    "SQLite",
    "Scope",
    "Server",
    "Settings",
    "open_projection",
]

logging.getLogger(__name__).addHandler(logging.NullHandler())
