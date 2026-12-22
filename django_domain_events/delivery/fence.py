from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from django_domain_events.declaration.registry import LEASE_HEADROOM
from django_domain_events.settings.setting import setting
from django_domain_events.types.delivery_status import DeliveryStatus


class Fence:
    """Optimistic ownership check for one delivery's writes."""

    def __init__(self, delivery: Any, worker_id: str | None = None) -> None:
        self.pk = delivery.pk
        # The owner this call believes it is, not the one the row now names.
        self.claimed_by = worker_id if worker_id is not None else delivery.claimed_by
        self.claimed_at = delivery.claimed_at
        self.lease_expires_at = delivery.lease_expires_at

    def _owned(self) -> Any:
        from django_domain_events.models.delivery_record import DeliveryRecord  # noqa: PLC0415 - needs the app registry

        return DeliveryRecord.objects.filter(
            pk=self.pk, claimed_by=self.claimed_by, claimed_at=self.claimed_at
        )

    def leased_for(self, delivery: Any, now: datetime, seconds: int) -> bool:
        """Whether the row as loaded is this call's, under the lease it needs."""
        if delivery.claimed_by != self.claimed_by or delivery.lease_expires_at is None:
            return False
        remaining = delivery.lease_expires_at - now
        return (
            timedelta(seconds=seconds) <= remaining <= timedelta(seconds=seconds * LEASE_HEADROOM)
        )

    def extend_lease(self, now: datetime, seconds: int | None = None) -> bool:
        """Push the lease out to cover this delivery alone."""
        lease = timedelta(seconds=seconds if seconds is not None else setting("LEASE_SECONDS"))
        extended = bool(self._owned().update(lease_expires_at=now + lease))
        if extended:
            self.lease_expires_at = now + lease
        return extended

    def write(self, **fields: Any) -> DeliveryStatus | None:
        """Record an outcome, or return ``None`` if the row is no longer ours."""
        if not self._owned().update(**fields):
            return None
        return fields["status"]
