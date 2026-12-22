from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from django.core.checks import Warning
from django.db import models

from django_domain_events.declaration.registry import registry
from django_domain_events.utils import has_table, owed


def check_recorded_events_are_declared(
    *, databases: Sequence[str] | None = None, **kwargs: Any
) -> list[Any]:
    """No event still owed names something the registry cannot decode."""
    from django_domain_events.models.delivery_record import DeliveryRecord  # noqa: PLC0415 - needs the app registry
    from django_domain_events.models.event_record import EventRecord  # noqa: PLC0415 - needs the app registry

    if not databases:
        return []

    table = EventRecord._meta.db_table
    owed_deliveries = DeliveryRecord.objects.filter(owed(), event=models.OuterRef("pk"))
    names: set[str] = set()
    for alias in databases:
        if not has_table(alias, table):
            continue
        names |= set(
            EventRecord.objects.using(alias)
            .filter(models.Exists(owed_deliveries))
            .values_list("name", flat=True)
            .distinct()
        )
    missing = sorted(n for n in names if registry.event_for_name(n) is None)
    if not missing:
        return []
    return [
        Warning(
            f"Deliveries are owed for events no longer declared: {', '.join(missing)}.",
            hint=(
                "Most often a renamed event. Pin the old identity with "
                "@event(name=...) on the class that replaced it, or replay the "
                "rows under the new name."
            ),
            id="django_domain_events.W002",
        )
    ]
