"""One local file per identity and subscription. Commit data and progress together."""

from .sqlite import Replica as Replica
from .sqlite import __all__ as __all__
