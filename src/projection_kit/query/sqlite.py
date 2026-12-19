"""Execute local plans, reconcile indexes and share concurrent watch reads."""

import re
from collections.abc import Iterable
from dataclasses import dataclass

from pydantic import BaseModel, TypeAdapter

from ..contracts.catalog import Catalog, IndexPaths
from ..contracts.models import Row
from ..replica.sqlite import Replica
from ..storage.sqlite import database_operation
from .compiler import _compile_view, index_plan
from .models import View

__all__ = ["configure_indexes", "explain", "read"]


def configure_indexes[T: BaseModel](
    replica: Replica[T], catalog: Catalog, indexes: IndexPaths
) -> None:
    """Reconcile managed SQLite indexes on the thread owning the replica.

    Args:
        replica: Open local database to update.
        catalog: Allowed field paths for this dataset.
        indexes: Catalog paths or LocalIndex definitions. Omitted managed indexes are removed.
    """
    apply_indexes(replica, index_plan(catalog, index_paths.validate_python(indexes)))


index_paths = TypeAdapter(IndexPaths)


@database_operation("configure local indexes")
def apply_indexes[T: BaseModel](replica: Replica[T], desired: dict[str, str]) -> None:
    db = replica.db
    existing = {
        name
        for _, name, *_ in db.execute("PRAGMA index_list(items)")
        if re.fullmatch(r"pk_field_[0-9a-f]+", name)
    }
    if existing == desired.keys():
        return
    with db:
        db.execute("BEGIN IMMEDIATE")
        for name in existing - desired.keys():
            db.execute(f"DROP INDEX {name}")
        for name in desired.keys() - existing:
            db.execute(f"CREATE INDEX {name} ON items({desired[name]})")


@database_operation("explain local view")
def explain[T: BaseModel](replica: Replica[T], catalog: Catalog, view: View) -> tuple[str, ...]:
    """Inspect the SQLite plan without reading result rows or returning bound values.

    Args:
        replica: Open replica on its owning thread.
        catalog: Allowed fields and operators.
        view: Local query to inspect.

    Returns:
        SQLite plan descriptions for diagnostics. Wording varies by SQLite version.
    """
    sql, params = _compile_view(catalog, view, include_key=True)
    # Cached EXPLAIN statements can retain a dropped index until the SQL changes.
    version = replica.db.execute("PRAGMA schema_version").fetchone()[0]
    plan = replica.db.execute(f"EXPLAIN QUERY PLAN /* {version} */ {sql}", params)
    return tuple(str(row[3]) for row in plan)


def read[T: BaseModel](replica: Replica[T], catalog: Catalog, view: View) -> tuple[Row[T], ...]:
    """Read one consistent page without contacting the hosted service.

    Args:
        replica: Open local replica on its owning thread.
        catalog: Allowed fields and operators for this replica.
        view: Filter, sort and page bounds.

    Returns:
        Matching rows in the requested order.
    """
    return read_shared(replica, catalog, view, None)


@dataclass
class SharedRows:
    """Only the replica worker may populate or read these immutable SQLite values."""

    records: tuple[tuple[str, str], ...] | None = None


@database_operation("read local view")
def read_shared[T: BaseModel](
    replica: Replica[T], catalog: Catalog, view: View, shared: SharedRows | None
) -> tuple[Row[T], ...]:
    """Stream ordinary reads. Overlapping watches share SQL but own their decoded models."""
    records: Iterable[tuple[str, str]]
    if shared is not None and shared.records is not None:
        records = shared.records
    else:
        sql, params = _compile_view(catalog, view, include_key=True)
        records = replica.db.execute(sql, params)
        if shared is not None:
            records = shared.records = tuple(records)
    return tuple(replica._decode_item(key, payload) for key, payload in records)
