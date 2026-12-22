from __future__ import annotations

from django.utils.module_loading import import_string

from django_domain_events.codecs.payload_codec import PayloadCodec
from django_domain_events.settings.setting import setting


def get_codec() -> PayloadCodec:
    """Build the configured codec."""
    return import_string(setting("CODEC"))()
