"""Map typed source values to the existing publication contracts."""

from collections.abc import Callable, Set
from dataclasses import dataclass
from typing import cast, overload

from pydantic import BaseModel, ConfigDict

from .models import Observation, Row, copy_data, require_model, specialize

__all__ = ["ModelAdapter"]


@dataclass(slots=True)
class _Attributes:
    """Let Pydantic read live attributes without treating a subclass as validated.

    Copy only the attributes Pydantic requests. Nested validators may mutate their
    inputs, and unrelated SDK fields may hold objects that cannot be copied.
    """

    __record: BaseModel
    __fallback: dict[str, str]

    def __getattr__(self, name: str) -> object:
        try:
            value = getattr(self.__record, name)
        except AttributeError:
            if name not in self.__fallback:
                raise
            value = getattr(self.__record, self.__fallback[name])
        return copy_data(value)


def project_value[S: BaseModel, T: BaseModel](
    source: S, target: type[T], transform: Callable[[S], T] | None
) -> T:
    """Prefer explicit aliases, then field names. Reuse only exact model instances."""
    if transform is not None:
        value = transform(source)
    elif type(source) is target:
        return cast(T, source)
    elif "validate_by_name" in ConfigDict.__annotations__:
        attributes = _Attributes(source, {})
        value = target.model_validate(attributes, from_attributes=True, by_name=True)
    else:
        # Pydantic 2.10 lacks the per-call by_name option.
        aliases = {
            alias: name
            for name, field in target.model_fields.items()
            if isinstance(alias := field.validation_alias, str)
        }
        value = target.model_validate(_Attributes(source, aliases), from_attributes=True)
    if type(value) is not target:
        raise TypeError("transform must return the declared target model")
    return value


class ModelAdapter[S: BaseModel, T: BaseModel]:
    """Map SDK records into public rows and versioned observations.

    Args:
        source: Concrete input model. Validate raw payloads at the API boundary.
        target: Public model populated from validation aliases, then matching field names.
            Omit only when the entire source model can be published.
        key: Return a stable nonempty ID.
        topics: Return the set of trusted grants for this record. Empty hides it.
        revision: Extract a nonnegative, increasing per-key version. Omit if the
            envelope, snapshot or durable change feed owns ordering.
        transform: Return a target instance for computed fields or nested conversions.

    Raises:
        TypeError: A model is not a concrete Pydantic type.
    """

    @overload
    def __init__(
        self: "ModelAdapter[S, S]",
        *,
        source: type[S],
        key: Callable[[S], str],
        topics: Callable[[S], Set[str]],
        revision: Callable[[S], int] | None = None,
        target: None = None,
        transform: None = None,
    ) -> None: ...

    @overload
    def __init__(
        self,
        *,
        source: type[S],
        key: Callable[[S], str],
        topics: Callable[[S], Set[str]],
        target: type[T],
        revision: Callable[[S], int] | None = None,
        transform: Callable[[S], T] | None = None,
    ) -> None: ...

    def __init__(
        self,
        *,
        source: type[S],
        key: Callable[[S], str],
        topics: Callable[[S], Set[str]],
        target: type[T] | None = None,
        revision: Callable[[S], int] | None = None,
        transform: Callable[[S], T] | None = None,
    ) -> None:
        require_model(source, "source")
        self._target = target if target is not None else cast(type[T], source)
        require_model(self._target, "target")
        self._source = source
        self._key = key
        self._topics = topics
        self._revision = revision
        self._transform = transform
        self._row: type[Row[T]] = specialize(Row, self._target)
        self._observation: type[Observation[T]] = specialize(Observation, self._target)

    def row(self, value: S) -> Row[T]:
        """Map one value for a snapshot or a feed that already owns revisions.

        Args:
            value: A validated source record.

        Returns:
            A complete public row with its key and grants.

        Raises:
            TypeError: Wrong input model, topic collection or transform result.
            ValidationError: Invalid row metadata or missing target fields.
        """
        if not isinstance(value, self._source):
            raise TypeError("expected the declared source model")
        topics = self._topics(value)
        if not isinstance(topics, Set):
            raise TypeError("topics must return a set of strings")
        return self._row(
            key=self._key(value),
            topics=frozenset(topics),
            value=project_value(value, self._target, self._transform),
        )

    def adapt(self, value: S, *, revision: int | None = None) -> Observation[T]:
        """Prepare a complete upsert for a page or direct commit.

        Args:
            value: Validated source record.
            revision: Version supplied by the envelope when no extractor is configured.

        Returns:
            The versioned public row. Use an explicit tombstone for deletion.

        Raises:
            ValueError: Missing or competing revision sources.
            ValidationError: The version or public row is invalid.
        """
        if (self._revision is None) == (revision is None):
            raise ValueError(
                "supply exactly one revision source or use row() with a snapshot or change feed"
            )
        row = self.row(value)
        if self._revision is not None:
            revision = self._revision(value)
        if revision is None:
            raise ValueError("revision extractor returned no revision")
        return self._observation(key=row.key, revision=revision, row=row)
