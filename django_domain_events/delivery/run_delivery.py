from __future__ import annotations

import random
from collections.abc import Callable
from datetime import datetime, timedelta
from typing import Any
from uuid import uuid4

from django.db import transaction
from django.utils import timezone

from django_domain_events.declaration.registry import registry
from django_domain_events.delivery.backoff import backoff
from django_domain_events.delivery.call_receiver import call_receiver
from django_domain_events.delivery.fence import Fence
from django_domain_events.delivery.moot import Moot
from django_domain_events.delivery.not_yet import NotYet
from django_domain_events.delivery.permanent_failure import PermanentFailure
from django_domain_events.delivery.retry_after import RetryAfter
from django_domain_events.delivery.utils import (
    OnDeferral,
    delivery_logger,
    lease_seconds,
    log_failure,
    report_failure,
)
from django_domain_events.delivery.write_alias import write_alias
from django_domain_events.scope.caused_by import caused_by
from django_domain_events.settings.get_around_delivery import get_around_delivery
from django_domain_events.settings.setting import setting
from django_domain_events.types.delivery_context import DeliveryContext
from django_domain_events.types.delivery_status import DeliveryStatus
from django_domain_events.types.registered_receiver import RegisteredReceiver
from django_domain_events.utils import (
    RETRYABLE,
    TERMINAL,
    decode_payload,
    parse_datetime,
)

# The receivers already warned about raising ``RetryAfter(counts=False)`` with
# no ``give_up_after``. Per process, because the warning is about a declaration
# and a twenty-thousand row burst should say so once, not twenty thousand times.
_WARNED_UNBOUNDED: set[str] = set()


def run_delivery(
    delivery_id: int,
    *,
    worker_id: str | None,
    claimed_by: str | None,
    claimed_at: str | None,
    on_deferral: OnDeferral | None,
) -> DeliveryStatus | None:
    """``deliver_one``, telling ``on_deferral`` of a deferral that did not count."""
    from django_domain_events.models.delivery_record import DeliveryRecord  # noqa: PLC0415 - needs the app registry

    if claimed_by is not None or claimed_at is not None:
        worker_id = worker_id if worker_id is not None else f"task-{uuid4().hex}"
        if not _take(delivery_id, claimed_by, claimed_at, worker_id):
            delivery_logger.info(
                "a task for delivery %s carried a claim the row no longer holds "
                "(%s at %s); it was not run. Another copy of the message took it, "
                "the queue held it past its lease, or the row has settled",
                delivery_id,
                claimed_by,
                claimed_at,
            )
            return None

    delivery = DeliveryRecord.objects.select_related("event").get(pk=delivery_id)
    now = timezone.now()
    if not _owed(delivery, now):
        delivery_logger.info(
            "delivery %s is %s and not owed now, so it was not run",
            delivery_id,
            delivery.status,
        )
        return None
    fence = Fence(delivery, worker_id)

    receiver = registry.receiver_for_key(delivery.receiver_key)
    seconds = lease_seconds(receiver)

    if (
        delivery.status == DeliveryStatus.CLAIMED
        and not fence.leased_for(delivery, now, seconds)
        and not fence.extend_lease(now, seconds)
    ):
        delivery_logger.warning(
            "worker %s lost delivery %s before running it; its lease had lapsed "
            "and another worker holds the row",
            worker_id,
            delivery_id,
        )
        return None

    if receiver is None:
        return fence.write(
            status=DeliveryStatus.ORPHANED,
            last_error=(
                f"No receiver is registered under {delivery.receiver_key!r}. It was "
                f"renamed, moved or deleted after this delivery was recorded."
            ),
            completed_at=now,
        )

    event_entry = registry.event_for_name(delivery.event.name)
    if event_entry is None:
        return _fail(
            fence,
            delivery,
            receiver,
            f"No event is registered under {delivery.event.name!r}, so its "
            f"payload cannot be rebuilt.",
        )

    try:
        event = decode_payload(
            event_entry.event_class, delivery.event.payload, delivery.event.version
        )
    except Exception as exc:
        outcome = fence.write(
            status=DeliveryStatus.DEAD,
            attempts=delivery.attempts + 1,
            last_error=f"{type(exc).__name__}: {exc}"[:2000],
            completed_at=timezone.now(),
        )
        if outcome is not None:
            log_failure(
                delivery,
                status=DeliveryStatus.DEAD,
                attempt=delivery.attempts + 1,
                error_type=type(exc).__name__,
            )
        return outcome

    attempt = delivery.attempts + 1
    context = DeliveryContext(
        event_id=delivery.event.pk,
        event_name=delivery.event.name,
        attempt=attempt,
        actor_key=delivery.event.actor_key,
        actor_label=delivery.event.actor_label,
        scope=delivery.event.scope,
        target=delivery.target,
        delivery_id=delivery.pk,
        due_at=delivery.due_at if delivery.due_at is not None else delivery.event.recorded_at,
        receiver_key=receiver.key,
        occurred_at=delivery.event.occurred_at,
        correlation_id=delivery.event.correlation_id,
    )
    around = _Around(context)
    committed = False

    def mark_committed() -> None:
        nonlocal committed
        committed = True

    try:
        around.enter()
        with (
            transaction.atomic(using=write_alias()),
            caused_by(delivery.event.pk, delivery.event.correlation_id),
        ):
            transaction.on_commit(mark_committed, using=write_alias())
            call_receiver(receiver.func, receiver.takes_context, event, context)
            acknowledged = timezone.now()
            outcome = fence.write(
                status=DeliveryStatus.SUCCEEDED,
                attempts=attempt,
                completed_at=acknowledged,
                succeeded_at=acknowledged,
            )
            if outcome is None:
                delivery_logger.warning(
                    "worker %s finished %s after its lease lapsed; the work was "
                    "rolled back and the row belongs to another worker. Raise "
                    "lease_seconds= on receiver %s if it runs this long",
                    worker_id,
                    delivery_id,
                    receiver.key,
                )
                transaction.set_rollback(True, using=write_alias())
            elif fence.lease_expires_at is not None and acknowledged > fence.lease_expires_at:
                delivery_logger.warning(
                    "worker %s finished delivery %s %.1f s past its lease; another relay could "
                    "have claimed it meanwhile. Raise lease_seconds= on receiver %s",
                    worker_id,
                    delivery_id,
                    (acknowledged - fence.lease_expires_at).total_seconds(),
                    receiver.key,
                )
    except Exception as exc:
        if committed:
            delivery_logger.exception(
                "an on-commit callback raised after delivery %s of receiver %s "
                "committed; the delivery succeeded and stands. Django skipped the "
                "callbacks registered after it in that transaction, including "
                "robust ones; register the receiver's own callbacks with "
                "robust=True",
                delivery_id,
                receiver.key,
            )
            return outcome
        around.raised = exc
        if isinstance(exc, NotYet):
            return _reschedule(fence, delivery, exc)
        if isinstance(exc, Moot):
            return _settle_moot(fence, delivery, exc, attempt)
        if isinstance(exc, RetryAfter) and not exc.counts:
            return _defer(fence, delivery, receiver, exc, attempt, on_deferral)
        return _fail(
            fence,
            delivery,
            receiver,
            f"{type(exc).__name__}: {exc}",
            attempt=attempt,
            terminal=isinstance(exc, PermanentFailure),
            requested_delay=exc.seconds if isinstance(exc, RetryAfter) else None,
            error_type=type(exc).__name__,
        )
    except BaseException as exc:
        around.raised = exc
        raise
    finally:
        around.exit()
    return outcome


class _Around:
    """The ``AROUND_DELIVERY`` hook for one attempt, entered and exited by hand."""

    def __init__(self, context: DeliveryContext) -> None:
        self.context = context
        self.raised: BaseException | None = None
        # The entered manager's bound ``__exit__``, or None while nothing is open.
        self._exit: Callable[..., object] | None = None

    def enter(self) -> None:
        """Resolve the hook, build its context manager and enter it."""
        factory = get_around_delivery()
        if factory is None:
            return
        manager = factory(self.context)
        exit_ = manager.__exit__
        manager.__enter__()
        self._exit = exit_

    def exit(self) -> None:
        """Close the hook, if one was entered, after the outcome was recorded."""
        exit_, self._exit = self._exit, None
        exc, self.raised = self.raised, None
        if exit_ is None:
            return
        try:
            if exc is None:
                exit_(None, None, None)
            else:
                exit_(type(exc), exc, exc.__traceback__)
        except Exception:
            delivery_logger.exception(
                "the AROUND_DELIVERY hook raised on exit from delivery %s of receiver %s; "
                "the delivery's outcome was already recorded and stands",
                self.context.delivery_id,
                self.context.receiver_key,
            )


def _owed(delivery: Any, now: datetime) -> bool:
    """Whether this row is still owed a run at this moment."""
    if delivery.status in TERMINAL:
        return False
    return not (delivery.status in RETRYABLE and delivery.available_at > now)


def _take(delivery_id: int, claimed_by: str | None, claimed_at: str | None, worker_id: str) -> bool:
    """Move a row from the claim a task message carries to this worker."""
    from django_domain_events.models.delivery_record import DeliveryRecord  # noqa: PLC0415 - needs the app registry

    taken = DeliveryRecord.objects.filter(
        pk=delivery_id,
        status=DeliveryStatus.CLAIMED,
        claimed_by=claimed_by,
        claimed_at=None if claimed_at is None else parse_datetime(claimed_at),
    ).update(claimed_by=worker_id, claimed_at=timezone.now())
    return bool(taken)


def _fail(
    fence: Fence,
    row: Any,
    receiver: RegisteredReceiver,
    message: str,
    attempt: int | None = None,
    *,
    terminal: bool = False,
    requested_delay: float | None = None,
    error_type: str | None = None,
) -> DeliveryStatus | None:
    """Record a failed attempt, dead-lettering once the budget is spent."""
    now = timezone.now()
    attempts = attempt if attempt is not None else row.attempts + 1
    exhausted = terminal or attempts >= row.max_attempts
    status = DeliveryStatus.DEAD if exhausted else DeliveryStatus.FAILED
    truncated = message[:2000]
    wait = (
        backoff(
            attempts,
            base=_or_setting(receiver.backoff_base_seconds, "BACKOFF_BASE_SECONDS"),
            cap=_or_setting(receiver.backoff_cap_seconds, "BACKOFF_CAP_SECONDS"),
            jitter=random.random(),
        )
        if requested_delay is None
        else _capped(row, requested_delay)
    )
    outcome = fence.write(
        status=status,
        attempts=attempts,
        last_error=truncated,
        completed_at=now if exhausted else None,
        available_at=now + wait,
    )
    if outcome is not None:
        report_failure(row, status=status, attempt=attempts, error=truncated, error_type=error_type)
    return outcome


def _defer(
    fence: Fence,
    row: Any,
    receiver: RegisteredReceiver,
    exc: RetryAfter,
    attempt: int,
    on_deferral: OnDeferral | None,
) -> DeliveryStatus | None:
    """Record a deferral that does not count, or the give-up that ends it."""
    message = f"{type(exc).__name__}: {exc}"
    if receiver.give_up_after is None:
        _warn_unbounded(receiver.key)
        return _fail(
            fence,
            row,
            receiver,
            message,
            attempt=attempt,
            requested_delay=exc.seconds,
            error_type=type(exc).__name__,
        )

    now = timezone.now()
    owed_since = row.due_at if row.due_at is not None else row.event.recorded_at
    if _given_up(owed_since, now, receiver.give_up_after):
        truncated = (
            f"Gave up: owed since {owed_since.isoformat()}, past "
            f"give_up_after={receiver.give_up_after}, and still deferred. {message}"
        )[:2000]
        outcome = fence.write(status=DeliveryStatus.DEAD, last_error=truncated, completed_at=now)
        if outcome is not None:
            report_failure(
                row,
                status=DeliveryStatus.DEAD,
                attempt=attempt,
                error=truncated,
                error_type=type(exc).__name__,
            )
        return outcome

    requested = _capped(row, exc.seconds)
    ceiling = timedelta(seconds=setting("MAX_RECEIVER_RETRY_DELAY_SECONDS"))
    truncated = message[:2000]
    outcome = fence.write(
        status=DeliveryStatus.FAILED,
        last_error=truncated,
        completed_at=None,
        available_at=now + min(requested * (1 + random.random()), ceiling),
    )
    if outcome is not None:
        report_failure(
            row,
            status=DeliveryStatus.FAILED,
            attempt=attempt,
            error=truncated,
            error_type=type(exc).__name__,
        )
        if on_deferral is not None:
            on_deferral(receiver.lane, requested.total_seconds())
    return outcome


def _reschedule(fence: Fence, row: Any, exc: NotYet) -> DeliveryStatus | None:
    """Move a row its receiver answered with ``NotYet`` to the time it named."""
    delivery_logger.debug(
        "receiver %s answered delivery %s with NotYet; it is due again at %s",
        row.receiver_key,
        row.pk,
        exc.until.isoformat(),
    )
    return fence.write(
        status=DeliveryStatus.PENDING,
        available_at=exc.until,
        due_at=exc.until,
        completed_at=None,
    )


def _settle_moot(fence: Fence, row: Any, exc: Moot, attempt: int) -> DeliveryStatus | None:
    """Settle a row its receiver found moot as CANCELLED: neither a success nor a failure."""
    delivery_logger.debug(
        "receiver %s found delivery %s moot on attempt %s: %s",
        row.receiver_key,
        row.pk,
        attempt,
        exc.reason,
    )
    return fence.write(
        status=DeliveryStatus.CANCELLED,
        attempts=attempt,
        last_error=f"moot: {exc.reason}"[:2000],
        completed_at=timezone.now(),
    )


def _given_up(owed_since: datetime, now: datetime, bound: timedelta) -> bool:
    """Whether a row owed since ``owed_since`` has reached ``bound`` at ``now``."""
    return now - owed_since >= bound


def _warn_unbounded(receiver_key: str) -> None:
    """Say once per process that a receiver defers with nothing to end it."""
    if receiver_key in _WARNED_UNBOUNDED:
        return
    _WARNED_UNBOUNDED.add(receiver_key)
    delivery_logger.warning(
        "receiver %s raised RetryAfter(counts=False) but declares no give_up_after, "
        "so nothing would ever end its deliveries; the deferral was counted against "
        "max_attempts instead. Declare give_up_after= on the receiver. Said once per "
        "process.",
        receiver_key,
    )


def _or_setting(declared: float | None, name: str) -> float:
    """A receiver's declared value, or the setting it overrides when it has none."""
    return setting(name) if declared is None else declared


def _capped(row: Any, seconds: float) -> timedelta:
    """A receiver's requested delay, clamped to ``MAX_RECEIVER_RETRY_DELAY_SECONDS``."""
    ceiling = setting("MAX_RECEIVER_RETRY_DELAY_SECONDS")
    if seconds > ceiling:
        delivery_logger.warning(
            "receiver %s asked for delivery %s to be retried in %ss, past "
            "MAX_RECEIVER_RETRY_DELAY_SECONDS of %ss; retrying in %ss instead",
            row.receiver_key,
            row.pk,
            seconds,
            ceiling,
            ceiling,
        )
        seconds = ceiling
    return timedelta(seconds=seconds)
