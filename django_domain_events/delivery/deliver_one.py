from __future__ import annotations

from django_domain_events.delivery.run_delivery import run_delivery
from django_domain_events.delivery.utils import (
    require_worker_id,
)
from django_domain_events.types.delivery_status import DeliveryStatus


def deliver_one(
    delivery_id: int,
    *,
    worker_id: str | None = None,
    claimed_by: str | None = None,
    claimed_at: str | None = None,
) -> DeliveryStatus | None:
    """Run one delivery and record its outcome. ``None`` means this call recorded none.

    The receiver's work and the acknowledgement commit together, so a receiver
    touching only this database is effectively once: the duplicate at-least-once
    owes you cannot be observed. Side effects outside the database are
    at-least-once, as promised.

    Every write here is a compare-and-set against the claim this call read, and
    the lease is extended to cover this one delivery before the receiver runs,
    unless the claim already leased it for this receiver.
    Both exist for the same reason: a claim can lapse while its worker is still
    alive, and a worker that has lost its row must not go on to write a verdict
    over whoever legitimately took it. Losing the row returns ``None`` rather
    than raising - it is an ordinary outcome of a lease expiring, not a fault.

    A row that is not owed is refused the same way, whoever asks: one already
    settled (succeeded, dead or orphaned), one that failed and is waiting out
    its backoff, or one whose due time has not come. Running any of them would
    repeat committed work, resurrect a dead letter past its budget, ignore a
    ``RetryAfter`` the destination sent, or do scheduled work early.

    A receiver answering ``NotYet`` has its row moved to the time it named,
    with no attempt spent, and this returns ``PENDING``: the one outcome that
    leaves the row owed and not failed.

    A receiver answering ``Moot`` has its work rolled back and its row settled
    ``CANCELLED`` with that attempt, ``last_error`` reading ``moot: <reason>``
    and no ``succeeded_at``; ``on_failure`` is not called. This returns
    ``CANCELLED``.

    ``claimed_by`` and ``claimed_at`` are the claim a task message carries, as
    the relay passed them to ``TaskBackend.enqueue``. Given them, this call
    first *takes* the row: one conditional update, committed before anything
    else runs, that succeeds only while the row is still CLAIMED under exactly
    that claim, and moves it to ``worker_id`` - or to an id minted for this one
    take. A second copy of the message, a copy the queue held past its lease,
    and a copy for a row that has since settled all fail the take and return
    ``None`` without running the receiver.

    A receiver deferring with ``RetryAfter(counts=False)`` is recorded here as
    anywhere, but pauses nothing: a pause belongs to the relay process that
    claimed the row's batch, and a call made directly holds no batch.
    """
    if worker_id is not None:
        require_worker_id(worker_id)
    return run_delivery(
        delivery_id,
        worker_id=worker_id,
        claimed_by=claimed_by,
        claimed_at=claimed_at,
        on_deferral=None,
    )
