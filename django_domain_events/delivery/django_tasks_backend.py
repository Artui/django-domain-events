from __future__ import annotations

from typing import Any

from django_domain_events.delivery.deliver_one import deliver_one


def deliver_delivery(delivery_id: int, claimed_by: str, claimed_at: str) -> None:
    """Run one delivery."""
    deliver_one(delivery_id, claimed_by=claimed_by, claimed_at=claimed_at)


class DjangoTasksBackend:
    """Hands deliveries to Django's Tasks framework.

    Django Tasks rather than Celery first: ``django.tasks`` is in core from 6.0
    and the ``django-tasks`` backport covers 4.2 through 6.0, so it spans this
    package's whole supported range with no broker to install.

    The import is lazy because the framework is not a dependency - a consumer
    using the relay directly should not have to have it.
    """

    def __init__(self, queue_name: str = "default") -> None:
        self.queue_name = queue_name

    def enqueue(self, delivery_id: int, claimed_by: str, claimed_at: str) -> None:
        _task()(queue_name=self.queue_name)(deliver_delivery).enqueue(
            delivery_id, claimed_by, claimed_at
        )


def _task() -> Any:
    """``django.tasks`` in core from 6.0, ``django_tasks`` from the backport."""
    try:
        from django.tasks import task  # noqa: PLC0415 - core from Django 6.0
    except ImportError:
        from django_tasks import task  # noqa: PLC0415 - the backport, optional
    return task
