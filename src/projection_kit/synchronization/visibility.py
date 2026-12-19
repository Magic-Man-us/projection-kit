"""Resolve equivalent grants and coalesce authorized edits for replay."""

from collections.abc import Iterable

from pydantic import BaseModel

from ..contracts.models import Change, Row, Scope

__all__: tuple[str, ...] = ()

type Visibility = tuple[str | None, str, frozenset[str]]


def visibility_key(scope: Scope) -> Visibility:
    """Share work for equivalent views. Each reader still has a separate receipt."""
    return scope.tenant_id, scope.policy_version, scope.topics


def coalesce[T: BaseModel](scope: Scope, changes: Iterable[Change[T]]) -> dict[str, Row[T] | None]:
    """Keep the last visible operation per key, including moves out of scope."""
    final: dict[str, Row[T] | None] = {}
    for c in changes:
        if c.after and c.after.topics & scope.topics:
            final[c.key] = c.after
        elif c.before and c.before.topics & scope.topics:
            final[c.key] = None
    return final
