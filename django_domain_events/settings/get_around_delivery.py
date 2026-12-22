from __future__ import annotations

from collections.abc import Callable
from contextlib import AbstractContextManager
from typing import Any

from django.utils.module_loading import import_string

from django_domain_events.settings.setting import setting
from django_domain_events.types.delivery_context import DeliveryContext


def get_around_delivery() -> Callable[[DeliveryContext], AbstractContextManager[Any]] | None:
    """The configured ``AROUND_DELIVERY`` factory, or None when there is none."""
    path = setting("AROUND_DELIVERY")
    return None if path is None else import_string(path)
