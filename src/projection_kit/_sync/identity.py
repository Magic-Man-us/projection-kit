"""Deterministic JSON for local identities and idempotency checks."""

import hashlib
import json
import math
from dataclasses import fields, is_dataclass
from datetime import datetime
from functools import lru_cache
from typing import Any

from pydantic import BaseModel, ConfigDict, RootModel, ValidationError
from pydantic_core import to_json, to_jsonable_python

from .._defaults import MAX_POSITION


def _member(value: object) -> object:
    """Build typed lookup keys, including UTC offsets inside composite members."""
    kind = type(value)
    if kind in (str, bool, int, float, bytes):
        return kind, value
    if isinstance(value, datetime):
        return kind, value.replace(tzinfo=None), value.utcoffset()
    if isinstance(value, BaseModel):
        return (
            kind,
            tuple(_member(getattr(value, n)) for n in type(value).model_fields),
            _member(value.model_extra),
        )
    if is_dataclass(value) and not isinstance(value, type):
        return kind, tuple(_member(getattr(value, f.name)) for f in fields(value))
    if isinstance(value, (tuple, list)):
        return kind, tuple(map(_member, value))
    if isinstance(value, (frozenset, set)):
        # Distinct Python members can share a wire timestamp during a DST fold.
        # Retain cardinality at every depth so a lossy round trip cannot compare equal.
        return kind, len(value), frozenset(map(_member, value))
    if isinstance(value, dict):
        return kind, len(value), frozenset((_member(k), _member(v)) for k, v in value.items())
    return kind, value


def same_value(left: object, right: object) -> bool:
    """Compare actual field values, including types hidden by ordinary Python equality.

    Inspect declared fields before serialization so aliases, omitted values and
    custom serializers cannot conceal a lossy conversion. Ignore cached properties.
    """
    if left is right:
        return True
    if type(left) is not type(right):
        return False
    if type(left) in (str, bool, int, float, bytes):
        return left == right
    # Compare rows and ordered sequences lazily to avoid copying entire payloads.
    if isinstance(left, BaseModel) and isinstance(right, BaseModel):
        for name in type(left).model_fields:
            if not same_value(getattr(left, name), getattr(right, name)):
                return False
        return same_value(left.model_extra, right.model_extra)
    if isinstance(left, (tuple, list)) and isinstance(right, (tuple, list)):
        return len(left) == len(right) and all(
            same_value(a, b) for a, b in zip(left, right, strict=True)
        )
    if isinstance(left, dict) and isinstance(right, dict):
        if len(left) != len(right):
            return False
        remaining = {_member(k): v for k, v in right.items()}
        for key, value in left.items():
            token = _member(key)
            if token not in remaining or not same_value(value, remaining.pop(token)):
                return False
        return True
    return _member(left) == _member(right)


def uses_serialization_aliases(model: type[object], *, inherited: bool = False) -> bool:
    """Pydantic 2.10 accepts the config key but always dumps by field name by default."""
    config = (
        model.model_config
        if issubclass(model, BaseModel)
        else getattr(model, "__pydantic_config__", None)
    )
    if config is None:
        return inherited  # Standard dataclasses inherit the enclosing serializer settings.
    return "serialize_by_alias" in ConfigDict.__annotations__ and bool(
        config.get("serialize_by_alias")
    )


def identity_hash(value: str) -> str:
    """Hash a pre-encoded identity without changing persisted key formats."""
    return hashlib.sha256(value.encode()).hexdigest()


def identity_data(
    model: BaseModel, *, by_alias: bool = False, legacy: bool = False
) -> dict[str, Any]:
    """Normalize only native unordered containers in a fresh serialization."""
    data = (
        model.model_dump(mode="json", round_trip=True, by_alias=True)
        if by_alias
        else model.model_dump(mode="json", round_trip=True)
    )
    normalize_sets(model, data, by_alias=by_alias, owner=type(model), legacy=legacy)
    return data


class IdentityError(ValueError):
    """A value cannot be represented faithfully by its JSON contract."""


def validate_numbers(value: object, *, document: bool = False) -> None:
    """Check serialized JSON numbers before a store can change their value or type.

    SQLite extracts larger integers as doubles. Native JSON documents must also
    survive PostgreSQL expanding positive exponents into integer literals.
    Walk JSON containers only, leaving numeric strings and booleans untouched.
    """
    if type(value) is int:
        if not -MAX_POSITION - 1 <= value <= MAX_POSITION:
            raise IdentityError("integer outside signed 64-bit numeric range")
    elif type(value) is float:
        if not math.isfinite(value) or (document and abs(value) >= 1e16):
            raise IdentityError("float outside supported numeric range")
    elif isinstance(value, (list, dict)):
        for child in value.values() if isinstance(value, dict) else value:
            validate_numbers(child, document=document)


def encode_identity(data: object) -> str:
    """Keep the persisted request digest format stable."""
    try:
        return json.dumps(data, sort_keys=True, allow_nan=False, separators=(",", ":"))
    except ValueError as exc:
        raise IdentityError("identity requires finite JSON numbers") from exc


def round_trips(model: BaseModel, encoded: str) -> bool:
    """Require both valid JSON input and preservation of the original field types."""
    try:
        restored = type(model).model_validate_json(encoded)
    except ValidationError:
        return False
    return same_value(restored, model)


def validated_identity(
    model: BaseModel, label: str, *, legacy: bool = False
) -> tuple[dict[str, Any], str]:
    """Prefer existing field names, falling back to aliases only for a lossless round trip."""
    previous: str | None = None
    for aliases in (False, True):
        data = identity_data(model, by_alias=aliases, legacy=legacy)
        encoded = encode_identity(data)
        if encoded == previous:
            break
        previous = encoded
        if round_trips(model, encoded):
            return data, encoded
    raise IdentityError(f"{label} must round-trip through its JSON representation")


@lru_cache(maxsize=128)
def _dataclass_aliases(owner: type[BaseModel], cls: type[Any]) -> dict[str, str]:
    """Read aliases already resolved by Pydantic in this owning model's schema."""
    pending: list[Any] = [owner.__pydantic_core_schema__]
    seen: set[int] = set()
    while pending:
        node = pending.pop()
        if id(node) in seen:
            continue
        seen.add(id(node))
        if isinstance(node, list):
            pending.extend(node)
        elif isinstance(node, dict):
            if node.get("type") == "dataclass" and node.get("cls") is cls:
                schema = node["schema"]
                while schema.get("type") != "dataclass-args" and "schema" in schema:
                    schema = schema["schema"]
                return {
                    field["name"]: field["serialization_alias"]
                    for field in schema.get("fields", ())
                    if field.get("serialization_alias") is not None
                }
            # Defaults and metadata can contain arbitrary application objects.
            pending.extend(v for k, v in node.items() if k not in ("metadata", "default", "config"))
    return {}


def normalize_sets(
    value: object,
    encoded: object,
    *,
    by_alias: bool,
    owner: type[BaseModel],
    inherited: bool = False,
    legacy: bool = False,
) -> object:
    """Sort sets in a fresh round-trip dump, preserving ordered sequences and aliases."""
    if isinstance(value, BaseModel):
        owner = type(value)
        inherited = uses_serialization_aliases(owner)
    elif is_dataclass(value) and not isinstance(value, type):
        # Earlier receipts inherited directly from the model, skipping enclosing dataclasses.
        if legacy:
            inherited = uses_serialization_aliases(owner)
        inherited = uses_serialization_aliases(type(value), inherited=inherited)

    def visit(member: object, item: object) -> object:
        return normalize_sets(
            member, item, by_alias=by_alias, owner=owner, inherited=inherited, legacy=legacy
        )

    if isinstance(value, RootModel):
        return visit(value.root, encoded)
    if isinstance(value, (set, frozenset)) and isinstance(encoded, str):
        # Json[set[T]] stores a JSON array as text. Leave custom encodings alone.
        if not legacy and encoded.startswith("[") and encoded == to_json(value).decode():
            return to_json(visit(value, json.loads(encoded))).decode()
    elif isinstance(encoded, list) and isinstance(value, (set, frozenset, list, tuple)):
        if len(value) == len(encoded):
            for i, member in enumerate(value):
                encoded[i] = visit(member, encoded[i])
            if isinstance(value, (set, frozenset)):
                encoded.sort(key=lambda item: json.dumps(item, sort_keys=True))
    elif isinstance(encoded, dict):
        use_alias = by_alias or inherited
        if isinstance(value, BaseModel):
            names = (
                (name, info.serialization_alias) for name, info in type(value).model_fields.items()
            )
        elif is_dataclass(value) and not isinstance(value, type):
            aliases = _dataclass_aliases(owner, type(value)) if use_alias else {}
            names = ((field.name, aliases.get(field.name)) for field in fields(value))
        elif isinstance(value, dict):
            for key, member in value.items():
                # JSON object keys are strings, even for typed integer or UUID keys.
                if not isinstance(key, str):
                    key = next(iter(to_jsonable_python({key: None})))
                if key in encoded:
                    encoded[key] = visit(member, encoded[key])
            return encoded
        else:
            return encoded

        for name, alias in names:
            key = alias if use_alias and alias is not None else name
            if key in encoded:
                encoded[key] = visit(getattr(value, name, None), encoded[key])
        if isinstance(value, BaseModel) and value.model_extra:
            visit(value.model_extra, encoded)
    return encoded
