"""Selected event payloads and validation shared by direct and durable senders."""

import json
from collections.abc import Awaitable, Callable
from typing import Any, Literal, Self

from pydantic import BaseModel, Field, SerializationInfo, field_serializer, model_validator

from ..contracts.identity import same_value
from ..contracts.models import Key, require_model, specialize

__all__ = ["Emission", "Publish"]


class Emission[T: BaseModel](
    BaseModel, frozen=True, extra="forbid", strict=True, json_schema_mode_override="validation"
):
    """Apply a sparse upsert or remove one previously visible record.

    Args:
        schema_version: Envelope format, currently 1.
        projection: Stable application name for this view.
        event_type: record.updated for inserts and patches, record.removed for removals.
        delivery_id: Increasing sender identity scoped to a destination lifetime.
        record_id: Stable key within this view.
        changes: Selected fields only. A null patch removes the record.

    Raises:
        ValueError: The operation and selected fields disagree.
    """

    schema_version: Literal[1] = 1
    projection: Key
    event_type: Literal["record.updated", "record.removed"]
    delivery_id: int = Field(gt=0)
    record_id: Key
    changes: T | None

    @property
    def is_removal(self) -> bool:
        """True for deletion or loss of visibility."""
        return self.changes is None

    @property
    def changed_fields(self) -> frozenset[str]:
        """Names supplied in the patch, including explicit nulls."""
        return frozenset(self.changes.model_fields_set) if self.changes is not None else frozenset()

    def changed(self, name: str) -> bool:
        """Check whether a field was sent.

        Args:
            name: Declared field name.

        Returns:
            True for a present value or clear. Removals have no fields.
        """
        return self.changes is not None and name in self.changes.model_fields_set

    @model_validator(mode="after")
    def _check_patch(self) -> Self:
        if (self.changes is None) != (self.event_type == "record.removed"):
            raise ValueError("only removals use null changes")
        if self.changes is not None:
            fields = self.changes.model_fields_set
            if not fields or not fields <= type(self.changes).model_fields.keys():
                raise ValueError("expected a nonempty selection of declared fields")
        return self

    @field_serializer("changes", when_used="unless-none")
    def _patch(self, value: T, info: SerializationInfo) -> dict[str, Any]:
        """Keep explicit nulls while omitting defaults absent from this patch."""
        fields = value.model_fields_set
        data = value.model_dump(mode=info.mode, include=fields, by_alias=False)
        if not isinstance(data, dict) or data.keys() != fields:
            raise ValueError("serialized patch must preserve every changed field")
        return data


type Publish[T: BaseModel] = Callable[[Emission[T]], Awaitable[None]]


def _selection(model: type[BaseModel]) -> None:
    require_model(model)
    fields = model.model_fields
    if not fields:
        raise ValueError("select at least one field")
    for name, field in fields.items():
        if field.validation_alias not in (None, name) or field.serialization_alias not in (
            None,
            name,
        ):
            raise ValueError(
                f"{name}: patch validation aliases and serialization aliases must match field names"
            )
        if field.exclude or field.exclude_if is not None:
            raise ValueError("omit excluded fields from the emission model")
        if len(fields) > 1 and field.is_required():
            raise ValueError("multi-field patches need defaults for omitted fields")


def _event[T: BaseModel](
    model: type[T], projection: str, delivery_id: int, key: str, patch: dict[str, Any] | None
) -> Emission[T]:
    """Validate exactly the selected JSON before handing it to an application."""
    changes = None
    if patch is not None:
        changes = model.model_validate_json(json.dumps(patch, allow_nan=False))
        if changes.model_fields_set != patch.keys():
            raise ValueError("pending fields do not match the emission model")
    event: Emission[T] = specialize(Emission, model)(
        projection=projection,
        delivery_id=delivery_id,
        record_id=key,
        event_type="record.removed" if patch is None else "record.updated",
        changes=changes,
    )
    if not same_value(event.model_dump(mode="json")["changes"], patch):
        raise ValueError("serialized patch must preserve every changed field")
    return event
