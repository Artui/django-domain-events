from __future__ import annotations

from typing import Any

from django.core.checks import Warning
from django.db import connections

from django_domain_events.delivery.utils import driver_listens
from django_domain_events.delivery.write_alias import write_alias
from django_domain_events.settings.setting import (
    setting,
)


def check_wake_driver_can_listen(**kwargs: Any) -> list[Any]:
    """``WAKE = "notify"`` on Postgres has a driver that can listen."""
    if (
        connections[write_alias()].vendor != "postgresql"
        or setting("WAKE") != "notify"
        or driver_listens()
    ):
        return []
    return [
        Warning(
            "WAKE is 'notify', but the database driver is psycopg2, which cannot "
            "listen for a notification. The relay polls every POLL_SECONDS "
            "instead, and fire() sends no NOTIFY.",
            hint=(
                'Set WAKE = "poll" in DJANGO_DOMAIN_EVENTS to say so and silence '
                "this, or install psycopg 3 to have the relay woken."
            ),
            id="django_domain_events.W008",
        )
    ]
