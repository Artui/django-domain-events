from __future__ import annotations

from contextvars import ContextVar
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class _Suppression:
    classes: tuple[type, ...]
    reason: str
    record: bool


_stack: ContextVar[tuple[_Suppression, ...]] = ContextVar(
    "django_domain_events_suppressed", default=()
)


def suppression_for(event_class: type) -> tuple[str, bool] | None:
    """The reason and the record flag if this class is suppressed, else None."""
    matches = [
        s
        for s in _stack.get()
        if not s.classes or any(issubclass(event_class, c) for c in s.classes)
    ]
    if not matches:
        return None
    return matches[-1].reason, all(s.record for s in matches)
