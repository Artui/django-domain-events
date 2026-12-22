from __future__ import annotations

from django.apps import AppConfig
from django.core.checks import Tags, register
from django.utils.module_loading import autodiscover_modules

from django_domain_events.checks.check_codec_dependency_is_installed import (
    check_codec_dependency_is_installed,
)
from django_domain_events.checks.check_database_measures_characters import (
    check_database_measures_characters,
)
from django_domain_events.checks.check_declared_events_are_decodable import (
    check_declared_events_are_decodable,
)
from django_domain_events.checks.check_no_orphaned_deliveries import check_no_orphaned_deliveries
from django_domain_events.checks.check_receivers_have_events import check_receivers_have_events
from django_domain_events.checks.check_recorded_events_are_declared import (
    check_recorded_events_are_declared,
)
from django_domain_events.checks.check_settings_keys_are_known import check_settings_keys_are_known
from django_domain_events.checks.check_wake_driver_can_listen import check_wake_driver_can_listen


class DjangoDomainEventsConfig(AppConfig):
    """Wires the registry up at startup."""

    name = "django_domain_events"
    verbose_name = "Domain events"
    default_auto_field = "django.db.models.BigAutoField"

    def ready(self) -> None:
        register(check_receivers_have_events)
        register(check_codec_dependency_is_installed)
        register(check_declared_events_are_decodable)
        register(check_settings_keys_are_known)
        register(check_wake_driver_can_listen)
        register(check_no_orphaned_deliveries, Tags.database)
        register(check_recorded_events_are_declared, Tags.database)
        register(check_database_measures_characters, Tags.database)

        autodiscover_modules("events")
