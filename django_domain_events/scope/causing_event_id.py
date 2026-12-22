from __future__ import annotations

from django_domain_events.scope.caused_by import _cause


def causing_event_id() -> int | None:
    """The event whose receiver is running right now, if any."""
    cause = _cause.get()
    return None if cause is None else cause[0]
