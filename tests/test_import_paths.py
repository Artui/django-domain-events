from __future__ import annotations

from importlib import import_module

import pytest

from django_domain_events.delivery import deliver
from django_domain_events.delivery.utils import delivery_logger

# Every name that moved to a module of its own, at the path it was importable from before.
MOVED = {
    "checks": {
        "check_codec_dependency_is_installed": "checks.check_codec_dependency_is_installed",
        "check_database_measures_characters": "checks.check_database_measures_characters",
        "check_declared_events_are_decodable": "checks.check_declared_events_are_decodable",
        "check_no_orphaned_deliveries": "checks.check_no_orphaned_deliveries",
        "check_receivers_have_events": "checks.check_receivers_have_events",
        "check_recorded_events_are_declared": "checks.check_recorded_events_are_declared",
        "check_settings_keys_are_known": "checks.check_settings_keys_are_known",
        "check_wake_driver_can_listen": "checks.check_wake_driver_can_listen",
    },
    "codecs.dataclass_codec": {"supported_annotation": "codecs.supported_annotation"},
    "delivery.celery_backend": {
        "TASK_NAME": "delivery.deliver_delivery_task",
        "deliver_delivery_task": "delivery.deliver_delivery_task",
    },
    "delivery.deliver": {
        "deliver_one": "delivery.deliver_one",
        "deliver_pending": "delivery.deliver_pending",
        "dispatch_one": "delivery.dispatch_one",
    },
    "delivery.fire": {
        "call_receiver": "delivery.call_receiver",
        "run_to_completion": "delivery.run_to_completion",
    },
    "delivery.wake": {
        "CHANNEL": "delivery.utils",
        "notify_relay": "delivery.notify_relay",
        "wait_for_work": "delivery.wait_for_work",
    },
    "scope.attributed": {"current_scope": "scope.current_scope"},
    "scope.causation": {
        "caused_by": "scope.caused_by",
        "causing_event_id": "scope.causing_event_id",
        "inherited_correlation_id": "scope.inherited_correlation_id",
    },
    "scope.suppressed": {"suppression_for": "scope.suppression_for"},
    "settings": {
        "DEFAULTS": "settings.setting",
        "SETTINGS_NAME": "settings.setting",
        "WAKE_MODES": "settings.setting",
        "get_around_delivery": "settings.get_around_delivery",
        "get_codec": "settings.get_codec",
        "get_relay_startup": "settings.get_relay_startup",
        "get_task_backend": "settings.get_task_backend",
        "setting": "settings.setting",
    },
    "types.scope": {"Actor": "types.actor"},
}


@pytest.mark.parametrize(
    ("old", "name", "home"),
    [(old, name, home) for old, names in MOVED.items() for name, home in names.items()],
)
def test_a_moved_name_is_still_exported_from_its_old_module(old: str, name: str, home: str) -> None:
    """``__all__`` is what tells a type checker the old path is public."""
    module = import_module(f"django_domain_events.{old}")
    assert getattr(module, name) is getattr(import_module(f"django_domain_events.{home}"), name)
    assert name in module.__all__


def test_the_delivery_logger_keeps_its_old_name_in_its_old_module() -> None:
    assert deliver.logger is delivery_logger
    assert "logger" in deliver.__all__
