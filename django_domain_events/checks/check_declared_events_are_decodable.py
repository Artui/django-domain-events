from __future__ import annotations

from typing import Any

from django.core.checks import Error

from django_domain_events.declaration.registry import registry
from django_domain_events.settings.get_codec import get_codec


def check_declared_events_are_decodable(**kwargs: Any) -> list[Any]:
    """Every declared event can be rebuilt by the configured codec."""
    codec = get_codec()
    inspect = getattr(codec, "unsupported_fields", None)
    if inspect is None:
        return []

    problems: list[Any] = []
    for registered in registry.events():
        for field_name, annotation in inspect(registered.event_class):
            problems.append(
                Error(
                    f"{registered.name}.{field_name} is annotated "
                    f"{annotation!r}, which {type(codec).__name__} cannot rebuild. "
                    "The event would be recorded and every durable delivery of it "
                    "would dead-letter.",
                    hint=(
                        "Nested dataclasses need the 'dacite' extra and CODEC set to "
                        "'django_domain_events.codecs.dacite_codec.DaciteCodec'. "
                        "Otherwise use a type the codec handles: str, int, float, bool, "
                        "Decimal, UUID, datetime, date, time, enums, literals, optionals, "
                        "and lists or tuples of those."
                    ),
                    id="django_domain_events.E005",
                )
            )
    return problems
