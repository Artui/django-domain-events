from __future__ import annotations

from typing import Any

from django.core.checks import Error

from django_domain_events.declaration.any_event import AnyEvent
from django_domain_events.declaration.registry import registry


def check_receivers_have_events(**kwargs: Any) -> list[Any]:
    """Every receiver listens for something that was declared."""
    problems = []
    for receiver in registry.receivers():
        if (
            receiver.event_class is not AnyEvent
            and registry.event_for_class(receiver.event_class) is None
        ):
            problems.append(
                Error(
                    f"Receiver {receiver.key!r} listens for "
                    f"{receiver.event_class.__name__}, which is not registered.",
                    hint="Decorate the event class with @event, or delete the receiver.",
                    id="django_domain_events.E001",
                )
            )
    return problems
