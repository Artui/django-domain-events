from __future__ import annotations

from celery import shared_task

from django_domain_events.delivery.deliver_one import deliver_one

#: Stable rather than derived from the module path, because messages already on
#: the broker name it: a module moved in a later release would otherwise strand
#: every message enqueued before the upgrade as an unregistered task.
TASK_NAME = "django_domain_events.deliver_delivery"


@shared_task(name=TASK_NAME, ignore_result=True)
def deliver_delivery_task(delivery_id: int, claimed_by: str, claimed_at: str) -> None:
    """Run one delivery in a Celery worker, taking the row under its claim."""
    deliver_one(delivery_id, claimed_by=claimed_by, claimed_at=claimed_at)
