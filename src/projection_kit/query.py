"""Typed local SQLite views over committed replica rows. No transport or UI imports."""

import re
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import Literal, Self

from pydantic import BaseModel, Field, FiniteFloat, TypeAdapter, model_validator
from pydantic_core import to_json

from ._defaults import MAX_POSITION
from ._sync.identity import validate_numbers
from .catalog import Catalog, FilterField, Operator, _index_spec, _IndexPaths
from .models import Contract, Key, Row
from .replica import Replica
from .storage import database_operation

__all__ = [
    "Group",
    "PagePosition",
    "Predicate",
    "View",
    "compile_view",
    "configure_indexes",
    "explain",
    "read",
]

type Scalar = str | bool | int | FiniteFloat
_COMPARISONS = {"eq": "=", "ne": "!=", "lt": "<", "lte": "<=", "gt": ">", "gte": ">="}
_JSON_TYPES = {
    "string": "('text')",
    "number": "('integer','real')",
    "boolean": "('true','false')",
}


class Predicate(Contract):
    """Compare one catalog field in a local View.

    Args:
        field: Serialized field path from the subscription catalog.
        op: Operator allowed for the field, such as "eq" or "in".
        value: Scalar operand, tuple of up to 256 values for "in", or None
            for "is_null". Use signed 64-bit integers or finite floats for numbers.
    """

    field: Key
    op: Operator
    value: Scalar | tuple[Scalar, ...] | None = None

    @model_validator(mode="after")
    def operand(self) -> Self:
        """Check the operand shape before validating the operation against a catalog.

        Returns:
            The predicate with its operand ready for catalog validation.

        Raises:
            ValueError: The operand has the wrong shape or an in-list exceeds 256 items.
        """
        if self.op == "in":
            if not isinstance(self.value, tuple) or len(self.value) > 256:
                raise ValueError("in requires at most 256 values")
        elif self.op == "is_null":
            if self.value is not None:
                raise ValueError("is_null takes no operand")
        elif self.value is None or isinstance(self.value, tuple):
            raise ValueError("expected one scalar operand")
        return self


class Group(Contract):
    """Combine filters into a nested local expression.

    Args:
        op: "and" requires every term to match. "or" requires at least one.
        terms: Nonempty tuple of predicates or groups. The complete expression
            may contain up to 128 nodes.
    """

    op: Literal["and", "or"]
    terms: tuple[Predicate | Self, ...] = Field(min_length=1, max_length=128)


class PagePosition(Contract):
    """Exclusive local page boundary. Use View.following to capture it from a row.

    Args:
        key: Last returned row key, also the tie breaker for field sorts.
        value: Serialized sort value. None represents a null, missing field or key sort.
    """

    key: Key
    value: Scalar | None = None

    @model_validator(mode="after")
    def _numeric_range(self) -> Self:
        validate_numbers(self.value)
        return self


class View(Contract):
    """Select an ordered page from a local replica without resubscribing.

    Args:
        filter: Predicate or Group to apply before pagination. None matches all.
        sort: Catalog path to order by. Omit to sort by record key. Ties on
            a field are resolved by ascending key.
        direction: "asc" or "desc" for the primary sort.
        limit: Rows per page, from 1 to 10,000 (default 100).
        offset: Number of matching rows to skip, starting at zero.
        after: Continue after this position in the same order with zero offset.
    """

    filter: Predicate | Group | None = None
    sort: Key | None = None
    direction: Literal["asc", "desc"] = "asc"
    limit: int = Field(default=100, ge=1, le=10000)
    offset: int = Field(default=0, ge=0, le=MAX_POSITION)
    after: PagePosition | None = None

    @model_validator(mode="after")
    def _check_position(self) -> Self:
        if self.after is not None:
            if self.offset:
                raise ValueError("use either after or offset")
            if self.sort is None and self.after.value is not None:
                raise ValueError("key order requires a key-only position")
        return self

    def following[T: BaseModel](self, last: Row[T]) -> Self:
        """Continue the view from a returned row, even if that row is later deleted.

        Args:
            last: Unmodified last row of a nonempty page from this view.

        Returns:
            A new view with the same filter, order and limit. Each read sees
            current committed data, so edits can move rows between pages.

        Raises:
            ValueError: The serialized sort field is not a scalar.
        """
        value: object = None
        if self.sort:
            value = last.model_dump(mode="json", round_trip=True)["value"]
            for part in self.sort.split("."):
                value = value.get(part) if isinstance(value, dict) else None
        position = PagePosition.model_validate({"key": last.key, "value": value})
        return self.model_copy(update={"after": position, "offset": 0})


def _path(field: FilterField) -> str:
    return f"'$.value.{field.key}'"


def _column(fields: dict[str, FilterField], key: str) -> str:
    if key not in fields:
        raise ValueError(f"unknown catalog field {key!r}")
    return f"json_extract(payload,{_path(fields[key])})"


def _json_type(field: FilterField) -> str:
    return f"json_type(payload,{_path(field)})"


def configure_indexes[T: BaseModel](
    replica: Replica[T], catalog: Catalog, indexes: _IndexPaths
) -> None:
    """Reconcile managed SQLite indexes on the thread owning the replica.

    Args:
        replica: Open local database to update.
        catalog: Allowed field paths for this dataset.
        indexes: Catalog paths or LocalIndex definitions. Omitted managed indexes are removed.
    """
    _apply_indexes(replica, _index_plan(catalog, _index_paths.validate_python(indexes)))


_index_paths = TypeAdapter(_IndexPaths)


def _index_plan(catalog: Catalog, indexes: _IndexPaths) -> dict[str, str]:
    fields = {f.key: f for f in catalog.fields}
    desired = {}
    for index in indexes:
        spec = _index_spec(index)
        # A colon cannot occur in a catalog path. Keep legacy single-field names intact.
        name = ":".join(spec.fields)
        columns = ", ".join(_column(fields, key) for key in spec.fields)
        if spec.direction == "desc":
            name += ":desc:"
            columns += " DESC"
        # Cover type checks on equality fields without interrupting sort or tie order.
        types = (_json_type(fields[key]) for key in spec.fields[:-1])
        desired["pk_field_" + name.encode().hex()] = ", ".join((columns, "key", *types))
    return desired


@database_operation("configure local indexes")
def _apply_indexes[T: BaseModel](replica: Replica[T], desired: dict[str, str]) -> None:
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


def compile_view(catalog: Catalog, view: View) -> tuple[str, list[Scalar]]:
    """Compile a local view for SQLite.

    Args:
        catalog: Allowed fields and operators.
        view: Requested filter, order and page bounds.

    Returns:
        SQL selecting row payloads and a separate list of bound values.
    """
    return _compile_view(catalog, view, include_key=False)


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


def _compile_view(catalog: Catalog, view: View, *, include_key: bool) -> tuple[str, list[Scalar]]:
    """Compile catalog-approved fields and operations into SQL and bound values.

    Charge nested groups and predicates to one shared budget. Check JSON types
    as well as extracted values because SQLite can conflate booleans and numbers."""
    fields = {f.key: f for f in catalog.fields}
    params: list[Scalar] = []
    remaining = 128

    def bind(value: Scalar) -> str:
        params.append(value)
        # Cursor ranges share one set of filter parameters.
        return f"?{len(params)}" if view.after else "?"

    def where(term: Predicate | Group) -> str:
        nonlocal remaining
        remaining -= 1
        if remaining < 0:
            raise ValueError("expression exceeds 128 nodes")
        if isinstance(term, Group):
            join = " AND " if term.op == "and" else " OR "
            return "(" + join.join(map(where, term.terms)) + ")"
        col = _column(fields, term.field)
        field = fields[term.field]
        if term.op not in field.operators:
            raise ValueError(f"{term.op} is unavailable for {field.key}")
        if term.value is None:
            return col + " IS NULL"
        values = term.value if isinstance(term.value, tuple) else (term.value,)
        for value in values:
            kind = (
                "string"
                if isinstance(value, str)
                else "boolean"
                if isinstance(value, bool)
                else "number"
            )
            if kind != field.kind:
                raise ValueError("invalid field operand")
            validate_numbers(value)
        # SQLite extracts JSON booleans as integers and containers as text.
        # Retain the indexed expression and check the original JSON type separately.
        if term.op == "in":
            if not values:
                return "0"
            condition = col + " IN (" + ",".join(map(bind, values)) + ")"
        elif term.op == "contains":
            condition = f"instr({col},{bind(values[0])})>0"
        else:
            condition = f"{col} {_COMPARISONS[term.op]} {bind(values[0])}"
        return f"({condition} AND {_json_type(field)} IN {_JSON_TYPES[field.kind]})"

    predicate = where(view.filter) if view.filter else "1"
    columns = "key,payload" if include_key else "payload"
    descending = view.direction == "desc"
    order = "key DESC" if descending else "key"
    if view.sort:
        col = _column(fields, view.sort)
        if view.after:
            return _seek(columns, predicate, col, descending, view.after, view.limit, bind), params
        order = col + (" DESC" if descending else " ASC") + ", key"
    elif view.after:
        predicate += f" AND key {'<' if descending else '>'} {bind(view.after.key)}"
    return (
        f"SELECT {columns} FROM items WHERE {predicate} ORDER BY {order} LIMIT ? OFFSET ?",
        [*params, view.limit, view.offset],
    )


def _seek(
    columns: str,
    predicate: str,
    col: str,
    descending: bool,
    after: PagePosition,
    limit: int,
    bind: Callable[[Scalar], str],
) -> str:
    """Seek disjoint index ranges in one SQLite snapshot.

    Keys always ascend within a tie, even for descending fields. A tuple
    comparison would reverse the keys and drop nulls. Limit each range before
    merging so a large tie or null group cannot fill the temporary sort.
    """
    key = bind(after.key)
    count = bind(limit)
    order = "rank DESC, key" if descending else "rank, key"
    parts: list[str] = []

    def add(condition: str, ordering: str = "key") -> None:
        parts.append(
            f"SELECT * FROM (SELECT key,payload,{col} AS rank FROM items "
            f"WHERE {predicate} AND {condition} ORDER BY {ordering} LIMIT {count})"
        )

    if after.value is None:
        add(f"{col} IS NULL AND key > {key}")
        if not descending:
            add(f"{col} IS NOT NULL", order)
    else:
        # Older SQLite versions can round JSON decimals differently from bound floats.
        value = f"json_extract({bind(to_json(after.value).decode())},'$')"
        add(f"{col} = {value} AND key > {key}")
        add(f"{col} {'<' if descending else '>'} {value}", order)
        if descending:
            add(f"{col} IS NULL")
    return f"SELECT {columns} FROM ({' UNION ALL '.join(parts)}) ORDER BY {order} LIMIT {count}"


def read[T: BaseModel](replica: Replica[T], catalog: Catalog, view: View) -> tuple[Row[T], ...]:
    """Read one consistent page without contacting the hosted service.

    Args:
        replica: Open local replica on its owning thread.
        catalog: Allowed fields and operators for this replica.
        view: Filter, sort and page bounds.

    Returns:
        Matching rows in the requested order.
    """
    return _read(replica, catalog, view, None)


@dataclass
class _SharedRows:
    """Only the replica worker may populate or read these immutable SQLite values."""

    records: tuple[tuple[str, str], ...] | None = None


@database_operation("read local view")
def _read[T: BaseModel](
    replica: Replica[T], catalog: Catalog, view: View, shared: _SharedRows | None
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
