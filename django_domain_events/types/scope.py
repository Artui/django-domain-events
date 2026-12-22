from __future__ import annotations

from dataclasses import dataclass, field, replace
from typing import Any
from uuid import UUID

from django_domain_events.types.actor import Actor

__all__ = ["Actor", "Scope"]


@dataclass(frozen=True, slots=True)
class Scope:
    """The ambient facts captured onto every event fired inside a block.

    Frozen, and nested blocks build a new one rather than mutating: a scope that
    could be edited from inside would let a receiver rewrite the attribution of
    events fired after it.
    """

    actor: Actor = field(default_factory=Actor)
    correlation_id: UUID | None = None
    data: dict[str, Any] = field(default_factory=dict)

    def merged(self, other: Scope) -> Scope:
        """Layer another scope over this one, keeping what it does not set."""
        return replace(
            self,
            actor=other.actor if other.actor else self.actor,
            correlation_id=other.correlation_id or self.correlation_id,
            data={**self.data, **other.data},
        )
