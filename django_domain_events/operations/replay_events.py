from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime, timedelta
from typing import Any

from django.db import transaction
from django.utils import timezone

from django_domain_events.declaration.registry import registry
from django_domain_events.delivery.notify_relay import notify_relay
from django_domain_events.delivery.write_alias import write_alias
from django_domain_events.types.delivery_context import DeliveryContext
from django_domain_events.types.delivery_mode import DeliveryMode
from django_domain_events.types.delivery_status import DeliveryStatus
from django_domain_events.types.registered_receiver import RegisteredReceiver
from django_domain_events.utils import (
    TERMINAL,
    decode_payload,
    resolve_due,
    resolve_targets,
    target_digest,
)


def replay_events(
    event_ids: Iterable[int], *, receiver_keys: Iterable[str] | None = None
) -> dict[str, int]:
    """Make these events owed again, and report what changed.

    The receiver set freezes at fire time, so deploying a new receiver does not
    hand it a backlog of week-old events. That is deliberate - and this is the
    other half of it: replay is an operation somebody invokes, with a name, and
    not an accident of a deploy.

    Two things happen, and they are counted separately because they are
    different decisions. A terminal delivery is *reopened*: it ran, and you want
    it to run again. A receiver with no row for the event is *added*: it did not
    exist when the event fired, and you are choosing to give it the backlog.

    Both are owed *now*, so both get ``due_at`` set to the moment of the
    replay. A receiver's ``give_up_after`` is measured from it, and measuring
    from the event's own timestamp would dead-letter a replayed month-old event
    on its first deferral
    (``test_a_replayed_old_event_is_not_dead_lettered_on_its_first_deferral``
    and ``test_a_row_a_replay_adds_is_owed_from_the_replay_too``).

    A receiver declared with ``due=`` is the exception: its due time is
    resolved again, through the resolver ``fire()`` uses, and both columns are
    written with the later of that and now. Replay is how a scheduled receiver
    is adopted - declare the expiry, replay the recent offers - and writing now
    would expire every open offer at once; an offer whose time has already
    passed is expired by the replay, owed from it. A ``due`` callable is called
    again, as a ``targets`` callable is, and raises to the operator on the same
    terms.

    A delivery still in flight is left alone. Reopening a claimed row would hand
    the same work to two receivers, which is the one thing the lease exists to
    prevent.

    A receiver declared with ``targets=`` has its callable **called again**, so
    a replay goes to the targets that exist now: a target it still returns is
    reopened or added exactly as a receiver is, and one it no longer returns is
    left as it was - neither reopened nor counted - because the callable has
    just said it is not owed this event. That includes a blank row written
    before the receiver gained ``targets=``. A replay is a new delivery, not a
    re-run of an old one, and a target registered after the event was fired
    receiving it is the point rather than a side effect.

    Calling the callable means rebuilding the event, so a fan-out receiver's
    replay fails loudly on a payload that no longer decodes, where a plain
    receiver's reopened row would dead-letter in the relay instead. Either is
    raised to the operator who asked; only the second waits to be found.
    """
    from django_domain_events.models.delivery_record import DeliveryRecord  # noqa: PLC0415 - needs the app registry
    from django_domain_events.models.event_record import EventRecord  # noqa: PLC0415 - needs the app registry

    wanted = set(receiver_keys) if receiver_keys is not None else None
    alias = write_alias()
    now = timezone.now()
    counts = {"reopened": 0, "added": 0}

    for record in EventRecord.objects.filter(pk__in=list(event_ids)).order_by("pk"):
        with transaction.atomic(using=alias):
            if (
                not EventRecord.objects.using(alias)
                .select_for_update()
                .filter(pk=record.pk)
                .exists()
            ):
                continue
            entry = registry.event_for_name(record.name)
            if entry is None:
                continue
            durable = sorted(
                (
                    r
                    for r in registry.receivers_for(entry.event_class)
                    if r.mode is DeliveryMode.DURABLE and (wanted is None or r.key in wanted)
                ),
                key=lambda r: r.key,
            )
            for receiver in durable:
                targets = {
                    target_digest(target): target
                    for target in _targets_now(receiver, record, entry.event_class)
                }
                existing = {
                    bytes(digest): status
                    for digest, status in DeliveryRecord.objects.filter(
                        event=record, receiver_key=receiver.key, target_digest__in=targets
                    ).values_list("target_digest", "status")
                }
                reopen = [d for d, status in existing.items() if status in TERMINAL]
                when = _due_now(receiver, record, entry.event_class, now)
                counts["reopened"] += DeliveryRecord.objects.filter(
                    event=record,
                    receiver_key=receiver.key,
                    target_digest__in=reopen,
                    status__in=TERMINAL,
                ).update(
                    status=DeliveryStatus.PENDING,
                    attempts=0,
                    available_at=when,
                    due_at=when,
                    claimed_by="",
                    claimed_at=None,
                    lease_expires_at=None,
                    completed_at=None,
                    last_error="",
                )
                missing = [digest for digest in targets if digest not in existing]
                if missing:
                    DeliveryRecord.objects.bulk_create(
                        [
                            DeliveryRecord(
                                event=record,
                                receiver_key=receiver.key,
                                target=targets[digest],
                                max_attempts=receiver.max_attempts,
                                available_at=when,
                                due_at=when,
                            )
                            for digest in missing
                        ],
                        ignore_conflicts=True,
                    )
                    counts["added"] += DeliveryRecord.objects.filter(
                        event=record, receiver_key=receiver.key, target_digest__in=missing
                    ).count()
    if counts["reopened"] or counts["added"]:
        notify_relay()
    return counts


def _targets_now(receiver: RegisteredReceiver, record: Any, event_class: type) -> list[str]:
    """The targets one receiver is owed this event at replay time."""
    if receiver.targets is None:
        return [""]
    context = DeliveryContext(
        event_id=record.pk,
        event_name=record.name,
        attempt=1,
        actor_key=record.actor_key,
        actor_label=record.actor_label,
        scope=record.scope,
        receiver_key=receiver.key,
        occurred_at=record.occurred_at,
        correlation_id=record.correlation_id,
    )
    event = decode_payload(event_class, record.payload, record.version)
    return resolve_targets(receiver.key, receiver.targets, event, context)


def _due_now(
    receiver: RegisteredReceiver, record: Any, event_class: type, now: datetime
) -> datetime:
    """When a row this replay reopens or adds for one receiver becomes due."""
    if receiver.due is None:
        return now
    event = (
        None
        if isinstance(receiver.due, timedelta)
        else decode_payload(event_class, record.payload, record.version)
    )
    return resolve_due(receiver.key, receiver.due, event, record.occurred_at, now)
