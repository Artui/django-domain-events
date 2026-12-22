from __future__ import annotations

import math
from typing import Any

from django.conf import settings
from django.core.checks import Error, Warning
from django.utils.module_loading import import_string

from django_domain_events.settings.setting import (
    DEFAULTS,
    SETTINGS_NAME,
    WAKE_MODES,
    setting,
)

# The names a reader reaches for instead: the app label, and the prose everyone
# writes. Neither is read, and neither fails.
_NEAR_MISS_SETTINGS_NAMES = ("DOMAIN_EVENTS", "DJANGO_DOMAIN_EVENT", "DOMAIN_EVENT")


def check_settings_keys_are_known(**kwargs: Any) -> list[Any]:
    """The settings dict holds no unknown keys, and its wake values are usable by the relay."""
    problems: list[Any] = []

    for name in _NEAR_MISS_SETTINGS_NAMES:
        if hasattr(settings, name):
            problems.append(
                Warning(
                    f"settings.{name} is set, but this package reads "
                    f"{SETTINGS_NAME!r}. Nothing in it is being used.",
                    hint=f"Rename it to {SETTINGS_NAME}.",
                    id="django_domain_events.W006",
                )
            )

    configured = getattr(settings, SETTINGS_NAME, {})
    unknown = sorted(set(configured) - set(DEFAULTS))
    if unknown:
        problems.append(
            Warning(
                f"{SETTINGS_NAME} has unrecognised key(s): {', '.join(unknown)}. They are ignored.",
                hint=f"Valid keys are: {', '.join(sorted(DEFAULTS))}.",
                id="django_domain_events.W007",
            )
        )

    problems.extend(_wake_setting_problems())
    problems.extend(_around_delivery_problems())
    problems.extend(_relay_prune_setting_problems())
    problems.extend(_prune_batch_problems())
    return problems


def _wake_setting_problems() -> list[Any]:
    """``WAKE`` and ``NOTIFY_COALESCE_SECONDS`` hold values the relay can use."""
    problems: list[Any] = []
    wake = setting("WAKE")
    if wake not in WAKE_MODES:
        problems.append(
            Error(
                f"WAKE is {wake!r}, which is not a wake mode.",
                hint=f"Use one of: {', '.join(repr(mode) for mode in WAKE_MODES)}.",
                id="django_domain_events.E006",
            )
        )
    interval = setting("NOTIFY_COALESCE_SECONDS")
    if isinstance(interval, bool) or not isinstance(interval, (int, float)) or not interval >= 0:
        problems.append(
            Error(
                f"NOTIFY_COALESCE_SECONDS is {interval!r}, which is not a number of "
                "seconds, zero or more.",
                hint="Use 0 to send every notification, or a positive number of seconds.",
                id="django_domain_events.E007",
            )
        )
    return problems


def _around_delivery_problems() -> list[Any]:
    """``AROUND_DELIVERY`` is None, or a dotted path to something callable."""
    path = setting("AROUND_DELIVERY")
    if path is None:
        return []
    if not isinstance(path, str):
        problem = f"is {path!r}, which is not a dotted path"
    else:
        try:
            factory = import_string(path)
        except ImportError as exc:
            problem = f"is {path!r}, which cannot be imported: {exc}"
        else:
            if callable(factory):
                return []
            problem = f"is {path!r}, which is not callable"
    return [
        Error(
            f"AROUND_DELIVERY {problem}. Every durable delivery would fail on entering it.",
            hint=(
                "Name a callable that takes a DeliveryContext and returns a context "
                "manager, by its dotted path, or set it to None."
            ),
            id="django_domain_events.E011",
        )
    ]


def _relay_prune_setting_problems() -> list[Any]:
    """``RELAY_PRUNE`` is a switch and ``RELAY_PRUNE_SECONDS`` a positive interval."""
    problems: list[Any] = []
    switch = setting("RELAY_PRUNE")
    if not isinstance(switch, bool):
        problems.append(
            Error(
                f"RELAY_PRUNE is {switch!r}, which is not a bool.",
                hint="Use True to let an idle relay prune, or False to schedule prune_events.",
                id="django_domain_events.E008",
            )
        )
    interval = setting("RELAY_PRUNE_SECONDS")
    if (
        isinstance(interval, bool)
        or not isinstance(interval, (int, float))
        or not (interval > 0 and math.isfinite(interval))
    ):
        problems.append(
            Error(
                f"RELAY_PRUNE_SECONDS is {interval!r}, which is not a finite number of "
                "seconds above zero.",
                hint=(
                    "Set RELAY_PRUNE to False to stop the relay pruning rather than a long "
                    "interval."
                ),
                id="django_domain_events.E009",
            )
        )
    return problems


def _prune_batch_problems() -> list[Any]:
    """``PRUNE_BATCH_ROWS`` is a positive whole number of rows."""
    size = setting("PRUNE_BATCH_ROWS")
    if isinstance(size, bool) or not isinstance(size, int) or size < 1:
        return [
            Error(
                f"PRUNE_BATCH_ROWS is {size!r}, which is not a positive whole number of rows.",
                hint=(
                    "Use the number of rows one prune transaction may delete; the default is 5000."
                ),
                id="django_domain_events.E010",
            )
        ]
    return []
