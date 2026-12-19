"""Typed local SQLite views over committed replica rows. No transport or UI imports."""

import re
from typing import Literal, Self

from pydantic import BaseModel, Field, FiniteFloat, TypeAdapter, model_validator

from ._defaults import MAX_POSITION
from ._sync.identity import validate_numbers
from .catalog import Catalog, FilterField, Operator, _IndexPaths
from .models import Contract, Key, Row
from .replica import Replica
from .storage import database_operation

__all__ = ["Group", "Predicate", "View", "compile_view", "configure_indexes", "read"]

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


class View(Contract):
    """Select an ordered page from a local replica without resubscribing.

    Args:
        filter: Predicate or Group to apply before pagination. None matches all.
        sort: Catalog path to order by. Omit to sort by record key. Ties on
            a field are resolved by ascending key.
        direction: "asc" or "desc" for the primary sort.
        limit: Rows per page, from 1 to 10,000 (default 100).
        offset: Number of matching rows to skip, starting at zero.
    """

    filter: Predicate | Group | None = None
    sort: Key | None = None
    direction: Literal["asc", "desc"] = "asc"
    limit: int = Field(default=100, ge=1, le=10000)
    offset: int = Field(default=0, ge=0, le=MAX_POSITION)


def _path(field: FilterField) -> str:
    return f"'$.value.{field.key}'"


def _column(fields: dict[str, FilterField], key: str) -> str:
    if key not in fields:
        raise ValueError(f"unknown catalog field {key!r}")
    return f"json_extract(payload,{_path(fields[key])})"


def configure_indexes[T: BaseModel](
    replica: Replica[T], catalog: Catalog, indexes: tuple[str, ...]
) -> None:
    """Reconcile managed SQLite indexes on the thread owning the replica.

    Args:
        replica: Open local database to update.
        catalog: Allowed field paths for this dataset.
        indexes: Distinct catalog paths, e.g. ("owner.id",). Omitted managed indexes are removed.
    """
    _apply_indexes(replica, _index_plan(catalog, _index_paths.validate_python(indexes)))


_index_paths = TypeAdapter(_IndexPaths)


def _index_plan(catalog: Catalog, indexes: tuple[str, ...]) -> dict[str, str]:
    fields = {f.key: f for f in catalog.fields}
    return {"pk_field_" + key.encode().hex(): _column(fields, key) for key in indexes}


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
            db.execute(f"CREATE INDEX {name} ON items({desired[name]}, key)")


def compile_view(catalog: Catalog, view: View) -> tuple[str, list[Scalar]]:
    """Compile a local view for SQLite.

    Args:
        catalog: Allowed fields and operators.
        view: Requested filter, order and page bounds.

    Returns:
        SQL selecting row payloads and a separate list of bound values.
    """
    return _compile_view(catalog, view, include_key=False)


def _compile_view(catalog: Catalog, view: View, *, include_key: bool) -> tuple[str, list[Scalar]]:
    """Compile catalog-approved fields and operations into SQL and bound values.

    Charge nested groups and predicates to one shared budget. Check JSON types
    as well as extracted values because SQLite can conflate booleans and numbers."""
    fields = {f.key: f for f in catalog.fields}
    params: list[Scalar] = []
    remaining = 128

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
            params.append(value)
        # SQLite extracts JSON booleans as integers and containers as text.
        # Retain the indexed expression and check the original JSON type separately.
        if term.op == "in":
            if not values:
                return "0"
            condition = col + " IN (" + ",".join("?" for _ in values) + ")"
        elif term.op == "contains":
            condition = f"instr({col},?)>0"
        else:
            condition = f"{col} {_COMPARISONS[term.op]} ?"
        kind_sql = f"json_type(payload,{_path(field)})"
        return f"({condition} AND {kind_sql} IN {_JSON_TYPES[field.kind]})"

    predicate = where(view.filter) if view.filter else "1"
    order = "key DESC" if view.direction == "desc" else "key"
    if view.sort:
        order = (
            _column(fields, view.sort) + (" DESC" if view.direction == "desc" else " ASC") + ", key"
        )
    columns = "key,payload" if include_key else "payload"
    return (
        f"SELECT {columns} FROM items WHERE {predicate} ORDER BY {order} LIMIT ? OFFSET ?",
        [*params, view.limit, view.offset],
    )


@database_operation("read local view")
def read[T: BaseModel](replica: Replica[T], catalog: Catalog, view: View) -> tuple[Row[T], ...]:
    """Read one consistent page without contacting the hosted service.

    Args:
        replica: Open local replica on its owning thread.
        catalog: Allowed fields and operators for this replica.
        view: Filter, sort and page bounds.

    Returns:
        Matching rows in the requested order.
    """
    sql, params = _compile_view(catalog, view, include_key=True)
    return tuple(
        replica._decode_item(key, payload) for key, payload in replica.db.execute(sql, params)
    )
