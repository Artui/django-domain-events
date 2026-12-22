from __future__ import annotations

from typing import Any

from django.utils.module_loading import import_string

from django_domain_events.settings.setting import setting


def get_task_backend() -> Any | None:
    """The configured task backend, or None when receivers run in the relay."""
    configured = setting("TASK_BACKEND")
    if configured is None:
        return None
    if isinstance(configured, str):
        return import_string(configured)()
    options = dict(configured)
    return import_string(options.pop("BACKEND"))(**options)
