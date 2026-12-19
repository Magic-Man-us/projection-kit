"""Public, explicitly selected scalar fields on the serialized projection."""

from collections.abc import Iterator, Set
from contextlib import contextmanager
from typing import Annotated, Literal, Self

from pydantic import AfterValidator, BaseModel, Field, StrictStr, field_validator, model_validator
from pydantic.json_schema import GenerateJsonSchema, JsonSchemaValue
from pydantic_core import core_schema

from ._sync.identity import uses_serialization_aliases
from .models import Contract, Key

__all__ = ["Catalog", "FilterField", "Kind", "LocalIndex", "Operator"]

Operator = Literal["eq", "ne", "lt", "lte", "gt", "gte", "contains", "in", "is_null"]


type Kind = Literal["string", "number", "boolean"]
_KINDS: dict[str, Kind] = {
    "integer": "number",
    "number": "number",
    "string": "string",
    "boolean": "boolean",
}
_DEFAULTS: dict[Kind, tuple[Operator, ...]] = {
    "string": ("eq", "ne", "in", "contains", "is_null"),
    "number": ("eq", "ne", "in", "lt", "lte", "gt", "gte", "is_null"),
    "boolean": ("eq", "ne", "in", "is_null"),
}


def _resolve(schema: JsonSchemaValue, node: JsonSchemaValue, key: str) -> JsonSchemaValue:
    """Follow local model references and unwrap nullable fields."""
    seen: set[str] = set()
    while True:
        if "anyOf" in node:
            choices = [v for v in node["anyOf"] if v.get("type") != "null"]
            if len(choices) != 1:
                return node
            node = choices[0]
        elif "$ref" in node:
            ref = node["$ref"]
            if ref in seen or not ref.startswith("#/$defs/"):
                raise ValueError(f"{key}: unsupported schema reference")
            seen.add(ref)
            node = schema["$defs"][ref.removeprefix("#/$defs/")]
        else:
            return node


def _scalar_kinds(schema: JsonSchemaValue, key: str) -> set[Kind | None]:
    """Return possible scalar types. None marks an unsupported alternative."""
    node = _resolve(schema, schema, key)
    for part in key.split("."):
        child = node.get("properties", {}).get(part, node.get("additionalProperties"))
        # Pydantic emits true (or omits the keyword) for unconstrained dict
        # values. Keep undeclared model extras and pattern keys out of scope.
        if (
            (child is True or child is None)
            and node.get("type") == "object"
            and "properties" not in node
            and "patternProperties" not in node
        ):
            child = {}
        if not isinstance(child, dict) or child.get("readOnly"):
            raise ValueError(f"{key}: unknown or read-only serialized field")
        node = _resolve(schema, child, key)

    if not node.keys() & {"type", "anyOf", "oneOf", "allOf"}:
        return set(_KINDS.values())
    choices = node.get("anyOf", [node])
    return {
        _KINDS.get(_resolve(schema, v, key).get("type", ""))
        for v in choices
        if v.get("type") != "null"
    }


def _scalar(schema: JsonSchemaValue, key: str, declared: Kind | None = None) -> Kind:
    kinds = _scalar_kinds(schema, key)
    if declared and declared in kinds:
        return declared
    if len(kinds) == 1 and (kind := kinds.pop()) is not None:
        return kind
    raise ValueError(f"{key}: expected a single string, number or boolean type")


class _StoredSchema(GenerateJsonSchema):
    """Each nested model controls its own aliases in a round-trip dump."""

    @contextmanager
    def _aliases(self, cls: type[object]) -> Iterator[None]:
        previous = self.by_alias
        self.by_alias = uses_serialization_aliases(cls, inherited=previous)
        try:
            yield
        finally:
            self.by_alias = previous

    def model_schema(self, schema: core_schema.ModelSchema) -> JsonSchemaValue:
        with self._aliases(schema["cls"]):
            return super().model_schema(schema)

    def dataclass_schema(self, schema: core_schema.DataclassSchema) -> JsonSchemaValue:
        with self._aliases(schema["cls"]):
            return super().dataclass_schema(schema)

    def json_schema(self, schema: core_schema.JsonSchema) -> JsonSchemaValue:
        """Round-trip dumps store Json[T] as JSON text, even when T is an object."""
        return {"type": "string"}


def _schema(model: type[BaseModel]) -> JsonSchemaValue:
    return model.model_json_schema(mode="serialization", schema_generator=_StoredSchema)


_FieldPath = Annotated[
    StrictStr, Field(pattern=r"^[a-zA-Z_][a-zA-Z0-9_]*(\.[a-zA-Z_][a-zA-Z0-9_]*)*$")
]


class LocalIndex(Contract):
    """Index equality fields followed by a sort field and the implicit ascending row key.

    Args:
        fields: Distinct serialized catalog paths in index order. Use one path
            for a directional sort or put equality filters first.
        direction: Order of the last field, ascending by default.
    """

    fields: tuple[_FieldPath, ...] = Field(min_length=1)
    direction: Literal["asc", "desc"] = "asc"

    @field_validator("fields", mode="before")
    @classmethod
    def _ordered(cls, value: object) -> object:
        # Plans loaded from YAML supply lists. Never infer column order from a set.
        return tuple(value) if isinstance(value, list) else value

    @model_validator(mode="after")
    def _unique(self) -> Self:
        if len(set(self.fields)) != len(self.fields):
            raise ValueError("duplicate index field")
        return self


def _index_spec(index: str | LocalIndex) -> LocalIndex:
    return LocalIndex(fields=(index,)) if isinstance(index, str) else index


def _distinct_indexes(paths: tuple[str | LocalIndex, ...]) -> tuple[str | LocalIndex, ...]:
    if len({_index_spec(path) for path in paths}) != len(paths):
        raise ValueError("duplicate index field")
    return paths


_IndexPaths = Annotated[
    tuple[_FieldPath | LocalIndex, ...], Field(strict=False), AfterValidator(_distinct_indexes)
]


def _validate_paths(model: type[BaseModel], paths: _IndexPaths) -> None:
    """Check subscription paths locally. Only the host catalog can narrow mixed scalar types."""
    schema = _schema(model)
    for index in paths:
        for key in _index_spec(index).fields:
            if not any(_scalar_kinds(schema, key)):
                raise ValueError(f"{key}: expected a scalar field")


class FilterField(Contract):
    """Declare one queryable scalar in the serialized row value.

    Args:
        key: Field path using dots for nested properties.
        label: Display text for the filter control.
        kind: Scalar type used to check operands. Declare it explicitly for
            mixed dictionary entries such as custom.rank in dict[str, Any].
        operators: Nonempty tuple of distinct operations allowed for this type.
    """

    key: _FieldPath
    label: Key
    kind: Kind
    operators: tuple[Operator, ...]

    @model_validator(mode="after")
    def check_operators(self) -> Self:
        """Reject duplicate or incompatible operators for this scalar type.

        Returns:
            The field with its permitted operators in declaration order.

        Raises:
            ValueError: Operators repeat or do not apply to this scalar kind.
        """
        if not self.operators or len(set(self.operators)) != len(self.operators):
            raise ValueError("supply distinct operators")
        if "contains" in self.operators and self.kind != "string":
            raise ValueError("contains requires a string")
        if self.kind == "boolean" and set(self.operators) & {"lt", "lte", "gt", "gte"}:
            raise ValueError("booleans are unordered")
        return self


class Catalog(Contract):
    """Limit local filters, indexes and sorting to declared fields.

    Args:
        fields: Tuple of field definitions with unique paths. An empty tuple
            leaves key ordering available without exposing value fields.
    """

    fields: tuple[FilterField, ...]

    @model_validator(mode="after")
    def unique_keys(self) -> Self:
        """Reject ambiguous catalog entries that share a field path.

        Returns:
            The catalog with its original field ordering.

        Raises:
            ValueError: Two catalog fields share a key.
        """
        if len({field.key for field in self.fields}) != len(self.fields):
            raise ValueError("duplicate field")
        return self

    @classmethod
    def from_model(cls, model: type[BaseModel], *, include: Set[str]) -> Self:
        """Derive a field catalog from the serialized model schema.

        Args:
            model: Pydantic row value class.
            include: Explicit set of scalar paths, such as {"status", "owner.name"}.

        Returns:
            A catalog with default operators for each selected scalar type.

        Raises:
            ValueError: The selection is not a set of strings or a path is unsupported.
        """
        if not isinstance(include, Set) or not all(isinstance(key, str) for key in include):
            raise ValueError("include must be a set of field paths")
        if not include:
            return cls(fields=())
        schema = _schema(model)
        fields = []
        for key in sorted(include):
            kind = _scalar(schema, key)
            fields.append(
                FilterField(
                    key=key,
                    label=key.replace("_", " ").capitalize(),
                    kind=kind,
                    operators=_DEFAULTS[kind],
                )
            )
        return cls(fields=tuple(fields))

    def validate_model(self, model: type[BaseModel]) -> None:
        """Verify that declared paths exist and have compatible scalar types.

        Args:
            model: Pydantic class used to serialize stored values.

        Raises:
            ValueError: A path or its declared kind conflicts with the model.
        """
        if not self.fields:
            return
        schema = _schema(model)
        for field in self.fields:
            kind = _scalar(schema, field.key, field.kind)
            if field.kind != kind:
                raise ValueError(f"{field.key}: expected {kind}, got {field.kind}")
