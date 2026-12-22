from __future__ import annotations

from uuid import UUID

from django_domain_events.scope.caused_by import _cause


def inherited_correlation_id() -> UUID | None:
    """The chain the running receiver belongs to, if any."""
    cause = _cause.get()
    return None if cause is None else cause[1]
