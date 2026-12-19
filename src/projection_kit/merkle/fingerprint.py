"""Internal v1 leaf encoding. Only hash already authorized wire rows."""

import hashlib
import json
import math
import struct
from time import perf_counter
from typing import Any

from pydantic import BaseModel

from ..contracts.identity import validate_numbers
from ..contracts.models import Row
from ..observability.signals import telemetry

__all__: tuple[str, ...] = ()

_json = json.JSONEncoder(ensure_ascii=False)


def _order(key: str) -> bytes:
    return key.encode("utf-16-be")


def _encode(value: object) -> str:
    if value is None or isinstance(value, (str, bool)):
        return _json.encode(value)
    if isinstance(value, (int, float)):
        if abs(value) > 2**53 - 1 or not math.isfinite(value):
            raise ValueError("number outside fingerprint range")
        return "n" + struct.pack(">d", value or 0).hex()
    if isinstance(value, list):
        return "[" + ",".join(map(_encode, value)) + "]"
    if isinstance(value, dict):
        members = (_encode(k) + ":" + _encode(value[k]) for k in sorted(value, key=_order))
        return "{" + ",".join(members) + "}"
    raise ValueError("unsupported fingerprint value")


def fingerprint[T: BaseModel](row: Row[T]) -> str:
    return fingerprint_value(row)[0]


def fingerprint_value[T: BaseModel](row: Row[T]) -> tuple[str, dict[str, Any]]:
    """Share one JSON projection between the portable and Python digests."""
    payload = row.model_dump(mode="json", round_trip=True, warnings="error")
    value = payload["value"]
    return _digest(payload["key"], row.topics, value).hex(), payload


def _digest(key: str, topics: frozenset[str], value: object) -> bytes:
    started = perf_counter()
    record = [key, sorted(topics, key=_order), value]
    digest = hashlib.sha256(b"projection-kit/leaf/v1\0" + _encode(record).encode()).digest()
    telemetry()._seconds("fingerprint", perf_counter() - started)
    return digest


def stored_leaf(payload: str | None) -> bytes | None:
    """Hash the exact stored representation. NULL disables repair for unsupported rows."""
    if payload is None:
        return None
    row = json.loads(payload)
    try:
        return _digest(row["key"], frozenset(row["topics"]), row["value"])
    except ValueError:
        # The portable range is a subset of the storage range. Only fallback
        # rows need another traversal, including fields after the first large number.
        validate_numbers(row["value"])
        return None
