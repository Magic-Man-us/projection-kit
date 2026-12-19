"""Compile approved catalog paths into SQL and bind every query operand."""

from collections.abc import Callable

from pydantic_core import to_json

from ..contracts.catalog import Catalog, FilterField, IndexPaths, index_spec
from ..contracts.identity import validate_numbers
from .models import Group, PagePosition, Predicate, Scalar, View

__all__ = ["compile_view"]

_COMPARISONS = {"eq": "=", "ne": "!=", "lt": "<", "lte": "<=", "gt": ">", "gte": ">="}
_JSON_TYPES = {
    "string": "('text')",
    "number": "('integer','real')",
    "boolean": "('true','false')",
}


def _path(field: FilterField) -> str:
    return f"'$.value.{field.key}'"


def _column(fields: dict[str, FilterField], key: str) -> str:
    if key not in fields:
        raise ValueError(f"unknown catalog field {key!r}")
    return f"json_extract(payload,{_path(fields[key])})"


def _json_type(field: FilterField) -> str:
    return f"json_type(payload,{_path(field)})"


def index_plan(catalog: Catalog, indexes: IndexPaths) -> dict[str, str]:
    fields = {f.key: f for f in catalog.fields}
    desired = {}
    for index in indexes:
        spec = index_spec(index)
        # A colon separates fields unambiguously because catalog paths exclude it.
        name = ":".join(spec.fields)
        columns = ", ".join(_column(fields, key) for key in spec.fields)
        if spec.direction == "desc":
            name += ":desc:"
            columns += " DESC"
        # Cover type checks on equality fields without interrupting sort or tie order.
        types = (_json_type(fields[key]) for key in spec.fields[:-1])
        desired["pk_field_" + name.encode().hex()] = ", ".join((columns, "key", *types))
    return desired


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
