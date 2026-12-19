"""Local query expressions and stable page positions."""

from typing import Literal, Self

from pydantic import BaseModel, Field, FiniteFloat, model_validator

from ..contracts.catalog import Operator
from ..contracts.identity import MAX_POSITION, validate_numbers
from ..contracts.models import Contract, Key, Row

__all__ = ["Group", "PagePosition", "Predicate", "View"]

type Scalar = str | bool | int | FiniteFloat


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
    def _operand(self) -> Self:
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
