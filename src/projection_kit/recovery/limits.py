"""Internal recovery limits grouped by the work they constrain.

Keep local verification independent of server reads and wire budgets.
These are resource ceilings, not user-facing projection settings.
"""

from typing import Annotated

from pydantic import Field

__all__: tuple[str, ...] = ()

Digest = Annotated[str, Field(pattern="^[0-9a-f]{64}$")]

# Frozen views and durable checkpoints
MAX_ROWS = 100_000
MAX_STORAGE = 64 * 1024 * 1024
MAX_SOURCE_ROWS = 4096
MAX_HISTORY = 4096
MAX_CACHE_BYTES = 8 * 1024 * 1024

# Comparison and wire limits
MAX_PROOF_ROWS = 4096
MAX_PATCH_ROWS = 4096
MAX_BYTES = 4 * 1024 * 1024
MAX_KEY_LENGTH = 512
MAX_PREFIXES = 256
REFINE_AT = 512
MAX_REFINED_GROUPS = MAX_PREFIXES // 16  # Four more bits per group.
ANSWER_SECONDS = 20
MAX_PENDING = 4
MAX_INDEXED_PENDING = 128

# SQLite verification and maintenance
MAX_LOCAL_ROWS = 4096
MAX_REFRESH_ROWS = 16_384
MAX_BATCH_ROWS = 4096
MAX_BATCH_PREFIXES = 32
REFRESH_AT = 8
AUDIT_SECONDS = 60
