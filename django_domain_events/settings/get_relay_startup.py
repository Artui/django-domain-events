from __future__ import annotations

from collections.abc import Callable

from django.utils.module_loading import import_string

from django_domain_events.settings.setting import setting


def get_relay_startup() -> Callable[..., object] | None:
    """The configured ``RELAY_STARTUP`` callable, or None when there is none."""
    path = setting("RELAY_STARTUP")
    return None if path is None else import_string(path)
