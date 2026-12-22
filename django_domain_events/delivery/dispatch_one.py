from __future__ import annotations

from django.core.exceptions import ImproperlyConfigured
from django.utils import timezone

from django_domain_events.declaration.registry import registry
from django_domain_events.delivery.fence import Fence
from django_domain_events.delivery.run_delivery import run_delivery
from django_domain_events.delivery.utils import (
    OnDeferral,
    delivery_logger,
    lease_seconds,
)
from django_domain_events.settings.get_task_backend import get_task_backend
from django_domain_events.types.delivery_status import DeliveryStatus


def dispatch_one(
    delivery_id: int, *, worker_id: str | None = None, on_deferral: OnDeferral | None = None
) -> DeliveryStatus | None:
    """Deliver this row, or hand it to the task backend if that is its site."""
    from django_domain_events.models.delivery_record import DeliveryRecord  # noqa: PLC0415 - needs the app registry

    receiver_key = (
        DeliveryRecord.objects.filter(pk=delivery_id).values_list("receiver_key", flat=True).first()
    )
    receiver = registry.receiver_for_key(receiver_key) if receiver_key else None
    if receiver is None or receiver.site != "task":
        return run_delivery(
            delivery_id,
            worker_id=worker_id,
            claimed_by=None,
            claimed_at=None,
            on_deferral=on_deferral,
        )

    backend = get_task_backend()
    if backend is None:
        raise ImproperlyConfigured(
            f"Receiver {receiver.key!r} declares site='task' but no TASK_BACKEND "
            f"is configured, so there is nothing to hand it to."
        )
    delivery = DeliveryRecord.objects.get(pk=delivery_id)
    fence = Fence(delivery, worker_id)
    now = timezone.now()
    seconds = lease_seconds(receiver)
    if delivery.status != DeliveryStatus.CLAIMED or not (
        fence.leased_for(delivery, now, seconds) or fence.extend_lease(now, seconds)
    ):
        delivery_logger.warning(
            "worker %s does not hold delivery %s, so it was not enqueued", worker_id, delivery_id
        )
        return None

    backend.enqueue(
        delivery_id, claimed_by=fence.claimed_by, claimed_at=fence.claimed_at.isoformat()
    )
    return None
