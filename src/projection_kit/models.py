"""Source revisions, journal positions and consumer cursors are distinct."""

from collections.abc import Callable, Iterable
from copy import deepcopy
from typing import Annotated, Self, TypeGuard, cast

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    GetCoreSchemaHandler,
    GetPydanticSchema,
    StringConstraints,
    model_validator,
)
from pydantic_core import core_schema

from ._defaults import MAX_POSITION
from ._sync.history import decode_history
from ._sync.identity import same_value

__all__ = [
    "Change",
    "Chunk",
    "Contract",
    "Contracts",
    "Cursor",
    "Frame",
    "Observation",
    "Page",
    "Resume",
    "Row",
    "Scope",
    "Snapshot",
]

# Immutable metadata prevents defaults leaking across fields on Pydantic 2.10.
Key = Annotated[str, StringConstraints(min_length=1)]
Position = Annotated[int, Field(ge=0, le=MAX_POSITION)]
PositivePosition = Annotated[Position, Field(gt=0)]


class Contract(BaseModel):
    """Base for strict, immutable wire models that reject unexpected fields."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True, hide_input_in_errors=True)


def _concrete_model(model: object) -> TypeGuard[type[BaseModel]]:
    return isinstance(model, type) and issubclass(model, BaseModel) and model is not BaseModel


def _require_model(model: object, name: str = "model") -> None:
    if not _concrete_model(model):
        raise TypeError(f"{name} must be a concrete Pydantic model class")


def _copy_data(value: object) -> object:
    """Isolate validated data without sharing private SDK resources.

    Prefer the normal copy protocol. If a private resource such as a lock cannot
    be copied, reconstruct only validated fields and extras. Pydantic initializes
    private defaults without rerunning field validators. Reject any change to
    public data, including alias collisions and post-init rewrites.
    """
    try:
        return deepcopy(value)
    except TypeError:
        if isinstance(value, BaseModel) and type(value).__deepcopy__ is BaseModel.__deepcopy__:
            fields = {name: getattr(value, name) for name in type(value).model_fields}
            fields.update(value.model_extra or {})
            result = type(value).model_construct(
                _fields_set=value.model_fields_set.copy(),
                **{name: _copy_data(item) for name, item in fields.items()},
            )
            if not same_value(value, result):
                raise ValueError("cannot copy model without changing its public fields") from None
            return result
        if type(value) is dict:
            return {_copy_data(k): _copy_data(v) for k, v in value.items()}
        for container in (list, tuple, set, frozenset):
            if type(value) is container:
                return container(_copy_data(item) for item in cast(Iterable[object], value))
        raise


def _validate_value[T: BaseModel](
    model: type[T], value: object, validate: Callable[[object], T]
) -> T:
    """Respect instance policy without letting nested validators mutate the caller's cache."""
    if isinstance(value, model):
        mode = model.model_config.get("revalidate_instances", "never")
        if mode == "never" or (mode == "subclass-instances" and type(value) is model):
            return value
        value = _copy_data(value)
    return validate(value)


def _instance_schema(model: object, handler: GetCoreSchemaHandler) -> core_schema.CoreSchema:
    """Trust application models only on Python input. Wrapping JSON would break strict datetime decoding."""
    schema = handler(model)
    if not _concrete_model(model):
        return schema

    def validate(value: object, inner: core_schema.ValidatorFunctionWrapHandler) -> object:
        return _validate_value(model, value, inner)

    return core_schema.json_or_python_schema(
        json_schema=schema,
        python_schema=core_schema.no_info_wrap_validator_function(validate, schema),
    )


_instance = GetPydanticSchema(_instance_schema)


class Row[T: BaseModel](Contract):
    """A complete record and the topic grants that make it visible.

    Args:
        key: Stable nonempty record ID, shared with its Observation.
        topics: A reader needs at least one matching topic. Use a frozenset,
            for example frozenset({"support"}). An empty set hides the row.
        value: Complete payload. Treat shared instances as read-only. Existing
            instances follow the declared model's revalidation policy and must
            survive a JSON round trip before storage. Store JSON integers within
            signed 64-bit bounds and use only finite floats.
    """

    key: Key
    topics: frozenset[Key]
    value: Annotated[T, _instance]


def _same_fields[T: BaseModel](left: Row[T] | None, right: Row[T] | None) -> bool:
    """Python equates True with 1 and False with 0, including inside nested fields."""
    return left is right or (
        left is not None
        and right is not None
        and left.key == right.key
        and left.topics == right.topics
        and same_value(left.value, right.value)
    )


class Observation[T: BaseModel](Contract):
    """Publish one source version of a record or explicitly delete it.

    Args:
        key: Stable ID. Must match row.key when a row is supplied.
        revision: Nonnegative source version for this key. Older versions are
            ignored. Reusing a version with different data causes a commit conflict.
        row: Complete replacement Row, or None to delete. Omitting a key from
            an incremental page leaves the stored record alone.
    """

    key: Key
    revision: Position
    row: Row[T] | None  # Explicit tombstone when absent.

    @model_validator(mode="after")
    def check_key(self) -> Self:
        """Reject a replacement whose row key differs from the observation key.

        Returns:
            The observation, preserving None for a deletion.

        Raises:
            ValueError: The row belongs to a different key.
        """
        if self.row is not None and self.row.key != self.key:
            raise ValueError("observation key differs from row")
        return self


class Page[T: BaseModel](Contract):
    """Return one batch from Source.fetch within a fixed time window.

    Args:
        observations: Tuple of updates and explicit deletions. May be empty.
        next_token: Opaque continuation for the same bounds. Use None on the
            last page. Blank or repeated tokens abort the scan.
    """

    observations: tuple[Observation[T], ...]
    next_token: Key | None = None


class Snapshot[T: BaseModel](Contract):
    """Reconcile a complete source inventory. Missing keys will be deleted.

    Args:
        revision: Positive source position shared by the entire inventory.
        total: Expected unique row count from the source manifest. A mismatch
            rejects the snapshot before reconciliation.
        rows: All live rows at that revision, with each key appearing once.
    """

    revision: PositivePosition
    total: Position
    rows: tuple[Row[T], ...]

    @model_validator(mode="after")
    def complete(self) -> Self:
        """Verify the manifest count and reject duplicate keys before inferring deletions.

        Returns:
            The complete snapshot in the supplied row order.

        Raises:
            ValueError: The declared total differs from the row count or a key repeats.
        """
        if len(self.rows) != self.total or len({row.key for row in self.rows}) != self.total:
            raise ValueError("snapshot requires exactly the declared number of unique rows")
        return self


class Change[T: BaseModel](Contract):
    """One committed journal entry used to replay a change for different readers.

    Args:
        seq: Projection sequence assigned at commit.
        key: ID shared by both versions.
        before: Previous row, or None on insertion. Determines prior visibility.
        after: New row, or None on deletion. At least one version must exist.
    """

    seq: Position
    key: Key
    before: Row[T] | None
    after: Row[T] | None

    @model_validator(mode="after")
    def check_rows(self) -> Self:
        """Require at least one version and verify both versions refer to this key.

        Returns:
            The change with its previous and current rows intact.

        Raises:
            ValueError: Both rows are absent or a row has a different key.
        """
        if self.before is None and self.after is None:
            raise ValueError("a change requires a previous or current row")
        if self.before is not None and self.before.key != self.key:
            raise ValueError("previous row key differs from change")
        if self.after is not None and self.after.key != self.key:
            raise ValueError("current row key differs from change")
        return self


class Scope(Contract):
    """Describe one reader's server-authorized view of a projection.

    Build this from trusted grants. Close existing watches when grants change.

    Args:
        reader: Stable principal ID used to bind the cursor.
        tenant_id: Tenant boundary for the cursor, if applicable.
        policy_version: Change this when the authorization policy changes.
        topics: Union of allowed topics. An empty frozenset grants no rows.
    """

    reader: Key
    tenant_id: Key | None = None
    policy_version: Key
    topics: frozenset[Key]


class Cursor(Contract):
    """Track how far a reader has applied one authorized projection.

    Args:
        binding: Opaque identifier from Projection.binding for this generation
            and scope. Changing either invalidates incremental replay.
        seq: Last included projection sequence, even if no rows were visible.
    """

    binding: Key
    seq: Position


class Resume(Contract):
    """Send the last committed signed receipt back on reconnect.

    Args:
        cursor: Position committed atomically with the local rows.
        signature: Server-issued 64-character lowercase hex digest. Preserve
            it together with its cursor.
    """

    cursor: Cursor
    signature: str = Field(pattern="^[a-f0-9]{64}$")


class Chunk(Contract):
    """Identify one ordered part of a replacement snapshot.

    Args:
        snapshot: Transfer ID shared by all parts.
        index: Zero-based position. Apply parts in order without gaps.
        final: True when the staged rows can replace the previous view.
    """

    snapshot: Key
    index: Position
    final: bool


class Frame[T: BaseModel](Contract):
    """Apply a scoped delta or replace a reader's view with a snapshot.

    Args:
        start: Exclusive previous sequence for a delta. None starts or continues
            a replacement snapshot.
        through: Inclusive cursor to commit once the whole update is applied.
        upserts: Complete visible rows to insert or replace.
        removes: Keys leaving the view through deletion or loss of visibility.
            Only deltas may contain removals.
        chunk: Snapshot transfer metadata. Stage parts until the final chunk.
    """

    start: Position | None  # None replaces the full scope.
    through: Cursor
    upserts: tuple[Row[T], ...]
    removes: tuple[Key, ...] = ()
    chunk: Chunk | None = None

    @model_validator(mode="after")
    def check_frame(self) -> Self:
        """Reject inconsistent intervals, snapshot removals and duplicate key operations.

        Returns:
            The frame in its original operation order.

        Raises:
            ValueError: The interval, snapshot chunks or per-key operations are inconsistent.
        """
        if self.chunk is not None and self.start is not None:
            raise ValueError("only snapshots can be chunked")
        if self.start is not None and self.start > self.through.seq:
            raise ValueError("backwards interval")
        if self.start is None and self.removes:
            raise ValueError("snapshot cannot contain removals")
        if self.start == self.through.seq and (self.upserts or self.removes):
            raise ValueError("empty interval cannot mutate rows")
        keys = [row.key for row in self.upserts] + list(self.removes)
        if len(set(keys)) != len(keys):
            raise ValueError("duplicate operation")
        return self

    @property
    def commit_cursor(self) -> Cursor | None:
        """Position eligible for a receipt after this frame commits.

        Intermediate snapshot chunks only stage data. They cannot move the
        visible cursor, even though they carry the final sequence in through.
        This derived property is never serialized.
        """
        return self.through if self.chunk is None or self.chunk.final else None

    def sse(self) -> str:
        """Encode a frame for an application-owned SSE stream.

        Returns:
            A projection event ending with a blank line. The data is a bare frame without the
            HTTP request ID or signed receipt.
        """
        return f"event: projection\ndata: {self.model_dump_json(round_trip=True)}\n\n"


def _continues_snapshot[T: BaseModel](current: Frame[T], following: Frame[T]) -> bool:
    """Require adjacent chunks from one frozen view before allowing a final commit."""
    return (
        current.chunk is not None
        and following.chunk is not None
        and following.through == current.through
        and following.chunk.snapshot == current.chunk.snapshot
        and following.chunk.index == current.chunk.index + 1
    )


def _specialize[M: BaseModel](contract: type[M], model: type[BaseModel]) -> type[M]:
    """Pydantic specializes the class at runtime while preserving its base API."""
    return cast(type[M], contract.__class_getitem__(model))


class Contracts[T: BaseModel]:
    """Build reusable row, change, frame, snapshot and page validation classes.

    Args:
        model: Concrete Pydantic value class, including one created dynamically.

    Raises:
        TypeError: The supplied type is not a concrete BaseModel subclass.
    """

    def __init__(self, model: type[T]) -> None:
        _require_model(model)
        self.model = model
        self.row: type[Row[T]] = _specialize(Row, model)
        self.change: type[Change[T]] = _specialize(Change, model)
        self.frame: type[Frame[T]] = _specialize(Frame, model)
        self.snapshot: type[Snapshot[T]] = _specialize(Snapshot, model)
        self.page: type[Page[T]] = _specialize(Page, model)

    def history(
        self,
        records: Iterable[tuple[str | bytes, bytes | None]],
        start: int,
        end: int,
        generation: str,
    ) -> list[Change[T]] | None:
        """Decode a complete journal interval for replay.

        Args:
            records: Ordered payloads and checksums. Legacy rows require a fresh snapshot.
            generation: Stable journal identity across writer restarts.
            start: Last sequence already applied.
            end: Last sequence required, inclusive.

        Returns:
            Validated changes or None for malformed, missing or out-of-order history.
        """
        return decode_history(self.change, records, start, end, generation)

    def encode(self, row: Row[T]) -> tuple[str, Row[T]]:
        """Check that a row survives storage without losing fields.

        Args:
            row: Record to validate against the declared model.

        Returns:
            The JSON string and the reconstructed row.

        Raises:
            ValueError: Validation failed or the decoded row differs from the input.
        """
        validated = self.row.model_validate(row)
        data = validated.model_dump_json(round_trip=True)
        restored = self.row.model_validate_json(data)
        if not _same_fields(restored, row):
            raise ValueError("row must round-trip through its declared projection model")
        return data, restored
