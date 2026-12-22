from __future__ import annotations

import dataclasses
import logging
import re
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta
from typing import Any

import pytest
from django.db import OperationalError, connection, transaction
from django.utils import timezone as django_timezone

from django_domain_events.declaration.receiver import receiver
from django_domain_events.declaration.registry import registry
from django_domain_events.delivery import deliver_pending as deliver_pending_module
from django_domain_events.delivery import run_delivery as run_delivery_module
from django_domain_events.delivery.claim_batch import claim_batch
from django_domain_events.delivery.deliver import deliver_one, deliver_pending
from django_domain_events.delivery.dispatch_one import dispatch_one
from django_domain_events.delivery.django_tasks_backend import deliver_delivery
from django_domain_events.delivery.drain_outbox import drain_outbox
from django_domain_events.delivery.fence import Fence
from django_domain_events.delivery.fire import fire
from django_domain_events.delivery.not_yet import NotYet
from django_domain_events.delivery.retry_after import RetryAfter
from django_domain_events.delivery.utils import delivery_logger
from django_domain_events.models.delivery_record import DeliveryRecord
from django_domain_events.models.event_record import EventRecord
from django_domain_events.models.lane_pause_record import LanePauseRecord
from django_domain_events.settings import get_codec, setting
from django_domain_events.types.delivery_context import DeliveryContext
from django_domain_events.types.delivery_failure import DeliveryFailure
from django_domain_events.types.delivery_mode import DeliveryMode
from django_domain_events.types.delivery_status import DeliveryStatus
from django_domain_events.types.registered_receiver import RegisteredReceiver
from tests.conftest import receiver_deleted, receiver_registered, receiver_replaced
from tests.testapp.events import OrderPlaced, SlowWork, Unheard, calls

pytestmark = pytest.mark.django_db(transaction=True)


def _fire(order: OrderPlaced) -> None:
    with transaction.atomic():
        fire(order)


def _delivery(key: str) -> DeliveryRecord:
    return DeliveryRecord.objects.select_related("event").get(receiver_key=key)


def _delivery_id(key: str) -> int:
    return DeliveryRecord.objects.values_list("pk", flat=True).get(receiver_key=key)


def test_deliver_pending_refuses_a_worker_id_wider_than_its_columns_before_any_claim(
    order: OrderPlaced,
) -> None:
    with transaction.atomic():
        fire(order)
    limit = min(
        LanePauseRecord._meta.get_field("worker_id").max_length,
        DeliveryRecord._meta.get_field("claimed_by").max_length,
    )
    with pytest.raises(ValueError, match="worker_id"):
        deliver_pending(worker_id="w" * (limit + 1))
    assert set(DeliveryRecord.objects.values_list("claimed_by", "attempts")) == {("", 0)}


def test_deliver_pending_takes_a_worker_id_of_exactly_its_columns_width(
    order: OrderPlaced, record: list[str]
) -> None:
    with transaction.atomic():
        fire(order)
    limit = min(
        LanePauseRecord._meta.get_field("worker_id").max_length,
        DeliveryRecord._meta.get_field("claimed_by").max_length,
    )
    assert deliver_pending(worker_id="w" * limit) == {DeliveryStatus.SUCCEEDED: 2}


def test_deliver_one_refuses_a_worker_id_wider_than_its_columns_before_the_take(
    order: OrderPlaced,
) -> None:
    with transaction.atomic():
        fire(order)
    pk = _delivery_id("testapp.durable_receiver")
    limit = min(
        LanePauseRecord._meta.get_field("worker_id").max_length,
        DeliveryRecord._meta.get_field("claimed_by").max_length,
    )
    with pytest.raises(ValueError, match="worker_id"):
        deliver_one(pk, worker_id="w" * (limit + 1))
    assert DeliveryRecord.objects.filter(pk=pk).values_list("claimed_by", "attempts").get() == (
        "",
        0,
    )


@pytest.mark.parametrize(
    "field", [DeliveryRecord.claimed_by.field, LanePauseRecord.worker_id.field], ids=str
)
def test_the_worker_id_limit_is_the_narrower_of_its_columns(
    field: object, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(field, "max_length", 10)
    with pytest.raises(ValueError, match="the limit is 10"):
        deliver_pending(worker_id="w" * 11)


def test_a_successful_delivery_records_its_outcome(order: OrderPlaced, record: list[str]) -> None:
    _fire(order)
    record.clear()

    assert deliver_one(_delivery_id("testapp.durable_receiver")) is DeliveryStatus.SUCCEEDED

    row = _delivery("testapp.durable_receiver")
    assert (row.status, row.attempts) == (DeliveryStatus.SUCCEEDED, 1)
    assert row.completed_at is not None
    assert record == ["durable:7"]


def test_the_payload_round_trips_through_the_real_codec(
    order: OrderPlaced, record: list[str]
) -> None:
    """Delivery rebuilds the event from the row rather than reusing the instance that was fired."""
    _fire(order)
    record.clear()
    deliver_pending()

    stored = EventRecord.objects.get()
    rebuilt = get_codec().decode(OrderPlaced, stored.payload, stored.version)
    assert rebuilt == order


def test_a_receiver_taking_context_is_told_its_attempt(
    order: OrderPlaced, record: list[str]
) -> None:
    _fire(order)
    record.clear()
    deliver_one(_delivery_id("testapp.with_context"))
    assert record == ["context:testapp.OrderPlaced:1"]


def test_a_deleted_receiver_leaves_the_row_orphaned(order: OrderPlaced, record: list[str]) -> None:
    """The cost of freezing the receiver set at fire time."""
    _fire(order)
    with receiver_deleted("testapp.durable_receiver"):
        assert deliver_one(_delivery_id("testapp.durable_receiver")) is DeliveryStatus.ORPHANED

    refreshed = _delivery("testapp.durable_receiver")
    assert refreshed.status == DeliveryStatus.ORPHANED
    assert "renamed, moved or deleted" in refreshed.last_error


def test_a_failing_receiver_is_retried_then_dead_lettered(
    order: OrderPlaced, record: list[str]
) -> None:
    """One failing receiver must not block the other four, so the row is per receiver."""
    _fire(order)
    row = _delivery("testapp.durable_receiver")
    row.max_attempts = 2
    row.save(update_fields=["max_attempts"])

    def explode(evt: OrderPlaced) -> None:
        raise RuntimeError("downstream is down")

    with receiver_replaced("testapp.durable_receiver", explode):
        assert deliver_one(_delivery_id("testapp.durable_receiver")) is DeliveryStatus.FAILED
        first = _delivery("testapp.durable_receiver")
        assert (first.attempts, first.completed_at) == (1, None)
        assert "downstream is down" in first.last_error

        DeliveryRecord.objects.filter(pk=first.pk).update(
            available_at=django_timezone.now() - timedelta(seconds=1)
        )
        assert deliver_one(_delivery_id("testapp.durable_receiver")) is DeliveryStatus.DEAD
        second = _delivery("testapp.durable_receiver")
        assert second.attempts == 2
        assert second.completed_at is not None

    assert _delivery("testapp.with_context").status == DeliveryStatus.PENDING


def test_a_receiver_raising_rolls_back_its_own_writes(
    order: OrderPlaced, record: list[str]
) -> None:
    """Work and acknowledgement commit together: a local receiver is effectively once."""
    _fire(order)

    def write_then_explode(evt: OrderPlaced) -> None:
        EventRecord.objects.create(
            name="testapp.side_effect", version=1, payload={}, occurred_at=evt.placed_at
        )
        raise RuntimeError("after the write")

    with receiver_replaced("testapp.durable_receiver", write_then_explode):
        deliver_one(_delivery_id("testapp.durable_receiver"))

    assert not EventRecord.objects.filter(name="testapp.side_effect").exists()


def test_an_undecodable_payload_is_terminal_not_a_stuck_loop(
    order: OrderPlaced, record: list[str]
) -> None:
    """One undecodable row must not stop the others, and it never will decode."""
    _fire(order)
    stored = EventRecord.objects.get()
    stored.payload = {**stored.payload, "currency": "GBP"}
    stored.save(update_fields=["payload"])

    assert deliver_one(_delivery_id("testapp.durable_receiver")) is DeliveryStatus.DEAD
    row = _delivery("testapp.durable_receiver")
    assert row.status == DeliveryStatus.DEAD
    assert "GBP" in row.last_error


def test_an_unregistered_event_name_fails_the_delivery(
    order: OrderPlaced, record: list[str]
) -> None:
    _fire(order)
    stored = EventRecord.objects.get()
    stored.name = "testapp.NoSuchEvent"
    stored.save(update_fields=["name"])

    assert deliver_one(_delivery_id("testapp.durable_receiver")) is DeliveryStatus.FAILED
    assert "No event is registered" in _delivery("testapp.durable_receiver").last_error


def test_deliver_pending_reports_what_it_did(order: OrderPlaced, record: list[str]) -> None:
    _fire(order)
    record.clear()
    assert deliver_pending() == {DeliveryStatus.SUCCEEDED: 2}
    assert deliver_pending() == {}


def test_deliver_pending_honours_a_limit(order: OrderPlaced, record: list[str]) -> None:
    _fire(order)
    record.clear()
    assert deliver_pending(limit=1) == {DeliveryStatus.SUCCEEDED: 1}
    assert DeliveryRecord.objects.filter(status=DeliveryStatus.PENDING).count() == 1


def test_a_failed_delivery_is_picked_up_by_the_next_pass(
    order: OrderPlaced, record: list[str]
) -> None:
    """FAILED is distinct from PENDING, yet both are owed and both get claimed."""
    _fire(order)
    row = _delivery("testapp.durable_receiver")
    row.status = DeliveryStatus.FAILED
    row.attempts = 1
    row.save(update_fields=["status", "attempts"])
    record.clear()

    assert deliver_pending() == {DeliveryStatus.SUCCEEDED: 2}


def test_a_failed_delivery_is_retried_through_a_real_claim(
    order: OrderPlaced, record: list[str]
) -> None:
    """Fail a delivery through _fail, then re-claim it the way a worker does."""
    calls: list[int] = []

    def flaky(evt: OrderPlaced) -> None:
        calls.append(1)
        if len(calls) < 2:
            raise RuntimeError("transient")

    with receiver_replaced("testapp.durable_receiver", flaky):
        with transaction.atomic():
            fire(order)
        for _ in range(5):
            drain_outbox()

    assert len(calls) == 2, "the failed delivery was never retried"
    assert _delivery("testapp.durable_receiver").status == DeliveryStatus.SUCCEEDED


def test_drain_delivers_everything_owed_not_one_batch(
    order: OrderPlaced, record: list[str]
) -> None:
    """Batch size is an implementation detail of the claim, not a cap."""
    fan_out = 2
    events = setting("BATCH_SIZE") + 5
    with transaction.atomic():
        for _ in range(events):
            fire(order)
    record.clear()

    drain_outbox()

    assert DeliveryRecord.objects.filter(status=DeliveryStatus.PENDING).count() == 0
    assert DeliveryRecord.objects.count() == events * fan_out


def test_deliver_pending_skips_rows_it_lost(order: OrderPlaced, record: list[str]) -> None:
    """A lost row is not an outcome to count."""

    def steal_everything_else(evt: OrderPlaced) -> None:
        DeliveryRecord.objects.exclude(receiver_key="testapp.durable_receiver").update(
            claimed_by="someone-else", claimed_at=django_timezone.now()
        )

    with transaction.atomic():
        fire(order)
        fire(order)
    with receiver_replaced("testapp.durable_receiver", steal_everything_else):
        counts = deliver_pending()

    lost = DeliveryRecord.objects.filter(claimed_by="someone-else").count()
    assert lost >= 2, "nothing was lost mid-pass, so the loop was never resumed"
    assert counts == {DeliveryStatus.SUCCEEDED: 2}


def test_a_write_conditioned_on_a_lapsed_claim_lands_nowhere(
    order: OrderPlaced, record: list[str]
) -> None:
    """A lease can lapse while its worker is still alive and mid-receiver."""
    with transaction.atomic():
        fire(order)
    claim_batch(worker_id="A", now=django_timezone.now(), lease=timedelta(seconds=-1), limit=10)
    zombie = Fence(_delivery("testapp.durable_receiver"))

    claim_batch(worker_id="B", now=django_timezone.now(), lease=timedelta(hours=1), limit=10)

    assert zombie.write(status=DeliveryStatus.FAILED, attempts=99) is None
    assert zombie.extend_lease(django_timezone.now()) is False

    row = _delivery("testapp.durable_receiver")
    assert (row.claimed_by, row.attempts) == ("B", 1), "B's claim spent A's lapse, not the 99"


def test_the_receiver_work_rolls_back_when_the_claim_is_lost(
    order: OrderPlaced, record: list[str]
) -> None:
    """Losing the row must not leave writes committed without an acknowledgement."""
    with transaction.atomic():
        fire(order)
    delivery_id = _delivery_id("testapp.durable_receiver")
    claim_batch(worker_id="A", now=django_timezone.now(), lease=timedelta(hours=1), limit=10)

    def steal_then_write(evt: OrderPlaced) -> None:
        DeliveryRecord.objects.filter(pk=delivery_id).update(
            claimed_by="B", claimed_at=django_timezone.now()
        )
        EventRecord.objects.create(
            name="testapp.side_effect", version=1, payload={}, occurred_at=evt.placed_at
        )

    with receiver_replaced("testapp.durable_receiver", steal_then_write):
        assert deliver_one(delivery_id, worker_id="A") is None

    assert not EventRecord.objects.filter(name="testapp.side_effect").exists()
    assert _delivery("testapp.durable_receiver").status == DeliveryStatus.CLAIMED


def test_the_lease_is_extended_to_cover_the_delivery_it_is_about_to_run(
    order: OrderPlaced, record: list[str]
) -> None:
    """A batch lease is one expiry across rows delivered serially, so it can lapse."""
    with transaction.atomic():
        fire(order)
    claim_batch(worker_id="w1", now=django_timezone.now(), lease=timedelta(seconds=1), limit=10)
    before = _delivery("testapp.durable_receiver").lease_expires_at

    deliver_one(_delivery_id("testapp.durable_receiver"), worker_id="w1")

    assert _delivery("testapp.durable_receiver").lease_expires_at > before


def test_a_worker_whose_lease_already_lapsed_delivers_nothing(
    order: OrderPlaced, record: list[str]
) -> None:
    """The check runs before the receiver: a worker that lost the row does no work."""
    with transaction.atomic():
        fire(order)
    delivery_id = _delivery_id("testapp.durable_receiver")
    claim_batch(worker_id="A", now=django_timezone.now(), lease=timedelta(hours=1), limit=10)
    DeliveryRecord.objects.filter(pk=delivery_id).update(
        claimed_by="B", claimed_at=django_timezone.now()
    )
    record.clear()

    assert deliver_one(delivery_id, worker_id="A") is None
    assert record == []


@pytest.mark.django_db
def test_a_receiver_can_declare_a_longer_lease(order: OrderPlaced, record: list[str]) -> None:
    """A long receiver cannot extend its lease: its writes are invisible until it ends."""
    with transaction.atomic():
        fire(SlowWork(value=1))
    row = DeliveryRecord.objects.filter(receiver_key="testapp.slow_receiver").get()
    now = django_timezone.now()
    claim_batch(worker_id="w1", now=now, lease=timedelta(seconds=1), limit=10)

    deliver_one(row.pk, worker_id="w1")

    ran = DeliveryRecord.objects.get(pk=row.pk)
    assert ran.status == DeliveryStatus.SUCCEEDED
    assert ran.lease_expires_at is not None
    assert ran.lease_expires_at > now + timedelta(seconds=setting("LEASE_SECONDS") * 3)


@pytest.mark.django_db
def test_a_receiver_without_one_gets_the_setting(order: OrderPlaced, record: list[str]) -> None:
    with transaction.atomic():
        fire(order)
    row = DeliveryRecord.objects.filter(receiver_key="testapp.durable_receiver").get()
    now = django_timezone.now()
    claim_batch(worker_id="w1", now=now, lease=timedelta(seconds=1), limit=10)

    captured = []
    original = DeliveryRecord.objects.get(pk=row.pk)

    def watch(evt):
        captured.append(DeliveryRecord.objects.get(pk=row.pk).lease_expires_at)

    with receiver_replaced("testapp.durable_receiver", watch):
        deliver_one(row.pk, worker_id="w1")

    assert original.lease_expires_at is not None
    assert captured[0] is not None
    assert captured[0] <= now + timedelta(seconds=setting("LEASE_SECONDS") + 5)


@pytest.mark.django_db
def test_an_orphaned_row_still_extends_before_it_is_written(
    order: OrderPlaced, record: list[str]
) -> None:
    """The receiver resolves before the lease, so a missing one still writes ORPHANED."""
    with transaction.atomic():
        fire(order)
    row = DeliveryRecord.objects.filter(receiver_key="testapp.durable_receiver").get()
    claim_batch(worker_id="w1", now=django_timezone.now(), lease=timedelta(seconds=60), limit=10)

    with receiver_deleted("testapp.durable_receiver"):
        assert deliver_one(row.pk, worker_id="w1") == DeliveryStatus.ORPHANED

    DeliveryRecord.objects.filter(pk=row.pk).update(
        status=DeliveryStatus.CLAIMED, claimed_by="someone-else", last_error=""
    )
    with receiver_deleted("testapp.durable_receiver"):
        assert deliver_one(row.pk, worker_id="w1") is None
    assert DeliveryRecord.objects.get(pk=row.pk).status == DeliveryStatus.CLAIMED


@pytest.mark.django_db(transaction=True)
def test_a_receivers_own_write_is_invisible_to_another_worker_until_it_commits(
    order: OrderPlaced, record: list[str]
) -> None:
    """Why lease_seconds= exists instead of an extend_lease() a receiver could call."""
    with transaction.atomic():
        fire(order)
    row = DeliveryRecord.objects.filter(receiver_key="testapp.durable_receiver").get()
    started = django_timezone.now()
    claim_batch(worker_id="w1", now=started, lease=timedelta(seconds=1), limit=10)

    seen: dict[str, object] = {}

    def receiver_that_extends_its_own_lease(evt: OrderPlaced) -> None:
        DeliveryRecord.objects.filter(pk=row.pk).update(
            lease_expires_at=django_timezone.now() + timedelta(hours=1)
        )

        def other_worker() -> None:
            connection.close()
            try:
                seen["lease"] = DeliveryRecord.objects.filter(pk=row.pk).values_list(
                    "lease_expires_at", flat=True
                )[0]
            except OperationalError as exc:
                # SQLite locks the table rather than serving a stale read.
                seen["lease"] = exc
            finally:
                connection.close()

        thread = threading.Thread(target=other_worker)
        thread.start()
        thread.join()

    with receiver_replaced("testapp.durable_receiver", receiver_that_extends_its_own_lease):
        deliver_one(row.pk, worker_id="w1")

    observed = seen["lease"]
    if isinstance(observed, OperationalError):
        return
    assert isinstance(observed, datetime)
    assert observed < started + timedelta(minutes=30), (
        "another worker must not see the extension the receiver wrote"
    )
    assert DeliveryRecord.objects.get(pk=row.pk).lease_expires_at > started + timedelta(
        minutes=30
    ), "and yet it did land, once the receiver had already finished"


def _set(key: str, **fields: object) -> int:
    """Hand-write a row into a state, the way a stale or repeated message finds it."""
    delivery_id = _delivery_id(key)
    DeliveryRecord.objects.filter(pk=delivery_id).update(**fields)
    return delivery_id


def test_a_settled_row_delivered_again_does_not_run_its_receiver_twice(
    order: OrderPlaced, record: list[str]
) -> None:
    """A redelivering queue hands deliver_one a row that already succeeded."""
    _fire(order)
    delivery_id = _delivery_id("testapp.durable_receiver")
    assert deliver_one(delivery_id) is DeliveryStatus.SUCCEEDED
    record.clear()

    assert deliver_one(delivery_id) is None

    assert record == []
    assert _delivery("testapp.durable_receiver").attempts == 1


def test_a_dead_row_is_not_run_or_resurrected(order: OrderPlaced, record: list[str]) -> None:
    """A dead letter is final."""
    _fire(order)
    delivery_id = _set(
        "testapp.durable_receiver",
        status=DeliveryStatus.DEAD,
        attempts=5,
        max_attempts=5,
        completed_at=django_timezone.now(),
    )
    record.clear()

    assert deliver_one(delivery_id) is None

    assert record == []
    row = _delivery("testapp.durable_receiver")
    assert (row.status, row.attempts) == (DeliveryStatus.DEAD, 5)


def test_an_orphaned_row_is_not_run(order: OrderPlaced, record: list[str]) -> None:
    """Each terminal status has its own test: dropping one from the set must fail."""
    _fire(order)
    delivery_id = _set(
        "testapp.durable_receiver",
        status=DeliveryStatus.ORPHANED,
        completed_at=django_timezone.now(),
    )
    record.clear()

    assert deliver_one(delivery_id) is None

    assert record == []
    assert _delivery("testapp.durable_receiver").status == DeliveryStatus.ORPHANED


def test_a_cancelled_row_is_not_run(order: OrderPlaced, record: list[str]) -> None:
    """A status missing from the terminal set reads as owed, so cancelled work runs."""
    _fire(order)
    delivery_id = _set(
        "testapp.durable_receiver",
        status=DeliveryStatus.CANCELLED,
        completed_at=django_timezone.now(),
    )
    record.clear()

    assert deliver_one(delivery_id) is None

    assert record == []
    assert _delivery("testapp.durable_receiver").status == DeliveryStatus.CANCELLED


def test_a_failed_row_not_yet_due_is_not_run(order: OrderPlaced, record: list[str]) -> None:
    """``available_at`` is the backoff, and a ``RetryAfter`` the receiver raised writes it too."""
    _fire(order)
    delivery_id = _set(
        "testapp.durable_receiver",
        status=DeliveryStatus.FAILED,
        attempts=1,
        available_at=django_timezone.now() + timedelta(hours=1),
    )
    record.clear()

    assert deliver_one(delivery_id) is None

    assert record == []
    row = _delivery("testapp.durable_receiver")
    assert (row.status, row.attempts) == (DeliveryStatus.FAILED, 1)


def test_a_failed_row_that_is_due_still_runs(order: OrderPlaced, record: list[str]) -> None:
    """Refusing every FAILED row would pass the test above and strand every retry."""
    _fire(order)
    delivery_id = _set(
        "testapp.durable_receiver",
        status=DeliveryStatus.FAILED,
        attempts=1,
        available_at=django_timezone.now() - timedelta(seconds=1),
    )
    record.clear()

    assert deliver_one(delivery_id) is DeliveryStatus.SUCCEEDED
    assert record == ["durable:7"]


def test_a_pending_row_not_yet_due_is_not_run(order: OrderPlaced, record: list[str]) -> None:
    """A scheduled row runs early only through an expiry on an open offer."""
    _fire(order)
    due = django_timezone.now() + timedelta(hours=48)
    delivery_id = _set("testapp.durable_receiver", available_at=due, due_at=due)
    record.clear()

    assert deliver_one(delivery_id) is None

    assert record == []
    assert _delivery("testapp.durable_receiver").status == DeliveryStatus.PENDING


def test_half_a_claim_takes_nothing(order: OrderPlaced, record: list[str]) -> None:
    """Either half of a claim alone triggers the take."""
    with transaction.atomic():
        fire(order)
    claim_batch(worker_id="w1", now=django_timezone.now(), lease=timedelta(hours=1), limit=10)
    row = _delivery("testapp.durable_receiver")
    record.clear()

    assert deliver_one(row.pk, claimed_by="w1") is None
    assert deliver_one(row.pk, claimed_at=row.claimed_at.isoformat()) is None

    assert record == []
    assert _delivery("testapp.durable_receiver").claimed_by == "w1"


def test_a_take_moves_the_row_to_the_named_worker(order: OrderPlaced, record: list[str]) -> None:
    """worker_id names who takes the row, so a task worker logs under its own name."""
    with transaction.atomic():
        fire(order)
    claim_batch(worker_id="w1", now=django_timezone.now(), lease=timedelta(hours=1), limit=10)
    row = _delivery("testapp.durable_receiver")
    record.clear()

    outcome = deliver_one(
        row.pk, worker_id="celery-7", claimed_by="w1", claimed_at=row.claimed_at.isoformat()
    )

    assert outcome is DeliveryStatus.SUCCEEDED
    after = _delivery("testapp.durable_receiver")
    assert after.claimed_by == "celery-7"
    assert after.claimed_at > row.claimed_at


def test_a_failed_row_claimed_early_on_purpose_still_runs(
    order: OrderPlaced, record: list[str]
) -> None:
    """ignore_backoff=True claims a row early because an operator asked for it."""
    _fire(order)
    _set(
        "testapp.durable_receiver",
        status=DeliveryStatus.FAILED,
        attempts=1,
        available_at=django_timezone.now() + timedelta(hours=1),
    )
    _set("testapp.with_context", status=DeliveryStatus.SUCCEEDED)
    record.clear()

    assert deliver_pending(ignore_backoff=True) == {DeliveryStatus.SUCCEEDED: 1}
    assert record == ["durable:7"]


@contextmanager
def _declared(key: str, **fields: object) -> Iterator[None]:
    """Change what one registered receiver declares, for the duration of a test."""
    entry = registry.receiver_for_key(key)
    original = {name: getattr(entry, name) for name in fields}
    for name, value in fields.items():
        object.__setattr__(entry, name, value)
    try:
        yield
    finally:
        for name, value in original.items():
            object.__setattr__(entry, name, value)


def _explode(evt: OrderPlaced) -> None:
    raise RuntimeError("downstream is down")


def _wait_after_failing(key: str) -> float:
    """Fail one attempt of ``key`` and return the delay it was scheduled for."""
    before = django_timezone.now()
    with receiver_replaced(key, _explode):
        assert deliver_one(_delivery_id(key)) is DeliveryStatus.FAILED
    return (_delivery(key).available_at - before).total_seconds()


def test_a_receiver_can_declare_its_own_backoff_base(
    order: OrderPlaced, record: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The curve is read at failure time, so a deploy reaches rows in flight."""
    monkeypatch.setattr(run_delivery_module.random, "random", lambda: 1.0)
    _fire(order)

    with _declared("testapp.durable_receiver", backoff_base_seconds=600):
        waited = _wait_after_failing("testapp.durable_receiver")

    assert 595 < waited < 605
    assert _wait_after_failing("testapp.with_context") < setting("BACKOFF_BASE_SECONDS") + 5


def test_a_receiver_can_declare_its_own_backoff_cap(
    order: OrderPlaced, record: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Ten attempts in, the 2-second base has doubled to 1024 seconds."""
    monkeypatch.setattr(run_delivery_module.random, "random", lambda: 1.0)
    _fire(order)
    _set("testapp.durable_receiver", attempts=9, max_attempts=20)
    _set("testapp.with_context", attempts=9, max_attempts=20)

    with _declared("testapp.durable_receiver", backoff_cap_seconds=30):
        waited = _wait_after_failing("testapp.durable_receiver")

    assert 25 < waited < 35
    assert _wait_after_failing("testapp.with_context") > 1000


def test_the_delivery_id_reaches_a_receiver_taking_context(
    order: OrderPlaced, record: list[str]
) -> None:
    """The id of the row being delivered, for correlating the receiver's record."""
    _fire(order)
    seen: list[DeliveryContext] = []

    with receiver_replaced("testapp.with_context", lambda evt, ctx: seen.append(ctx)):
        deliver_one(_delivery_id("testapp.with_context"))

    assert [ctx.delivery_id for ctx in seen] == [_delivery_id("testapp.with_context")]


def _laned_mail() -> RegisteredReceiver:
    return RegisteredReceiver(
        key="tests.mail",
        event_class=OrderPlaced,
        func=lambda evt: calls.append("mail"),
        mode=DeliveryMode.DURABLE,
        takes_context=False,
        max_attempts=5,
        eager=False,
        site="relay",
        lane="mail",
    )


def test_deliver_pending_serves_the_lane_it_is_given(order: OrderPlaced, record: list[str]) -> None:
    with receiver_registered(_laned_mail()):
        _fire(order)
        record.clear()

        assert deliver_pending(lane="mail") == {DeliveryStatus.SUCCEEDED: 1}
        assert record == ["mail"]
        assert deliver_pending(lane="default") == {DeliveryStatus.SUCCEEDED: 2}
        assert "mail" not in record[1:]


def test_deliver_pending_with_no_lane_serves_every_lane(
    order: OrderPlaced, record: list[str]
) -> None:
    """drain_outbox() is built on this and promises everything owed."""
    with receiver_registered(_laned_mail()):
        _fire(order)

        assert deliver_pending() == {DeliveryStatus.SUCCEEDED: 3}


def _throttled_mail(seen: list[int]) -> RegisteredReceiver:
    """A mail-lane receiver whose destination is throttling: every call defers without counting."""

    def throttled(evt: OrderPlaced) -> None:
        seen.append(evt.order_id)
        if len(seen) > 5:
            raise _Runaway("a throttled lane kept being claimed")
        raise RetryAfter(30, reason="throttled", counts=False)

    return RegisteredReceiver(
        key="tests.throttled",
        event_class=OrderPlaced,
        func=throttled,
        mode=DeliveryMode.DURABLE,
        takes_context=False,
        max_attempts=5,
        eager=False,
        site="relay",
        lane="mail",
        give_up_after=timedelta(days=1),
    )


class _Runaway(BaseException):
    """A BaseException, so delivery does not record it as a failure."""


def _given_back(key: str) -> list[int]:
    """The rows of ``key`` handed back: still CLAIMED, with a lease in the past."""
    return sorted(
        DeliveryRecord.objects.filter(
            receiver_key=key,
            status=DeliveryStatus.CLAIMED,
            lease_expires_at__lt=django_timezone.now(),
        ).values_list("pk", flat=True)
    )


def test_a_deferral_sets_its_lane_aside_and_the_pass_delivers_the_rest(
    order: OrderPlaced, record: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Serving every lane, the pass claims each lane in turn, so a batch is one lane's."""
    seen: list[int] = []
    claimed: list[str | None] = []
    real = deliver_pending_module.claim_batch

    def spy(**kwargs: Any) -> list[int]:
        claimed.append(kwargs["lane"])
        return real(**kwargs)

    with receiver_registered(dataclasses.replace(_throttled_mail(seen), lane="bulk")):
        for _ in range(3):
            _fire(order)
        monkeypatch.setattr(deliver_pending_module, "claim_batch", spy)

        assert deliver_pending() == {DeliveryStatus.FAILED: 1, DeliveryStatus.SUCCEEDED: 6}

        assert claimed == ["bulk", "default", "default"]
        assert len(seen) == 1, "the throttled lane's other rows were attempted"
        handed_back = _given_back("tests.throttled")
        assert len(handed_back) == 2
        taken = claim_batch(
            worker_id="w2",
            now=django_timezone.now(),
            lease=timedelta(minutes=5),
            limit=10,
            lane="bulk",
        )
        assert sorted(taken) == handed_back, "another worker could not take them at once"
    assert not LanePauseRecord.objects.exists(), "a pass with no clock recorded a pause"


def test_a_deferral_in_the_lane_a_pass_serves_ends_the_pass(
    order: OrderPlaced, record: list[str]
) -> None:
    seen: list[int] = []
    with receiver_registered(_throttled_mail(seen)):
        for _ in range(3):
            _fire(order)

        assert deliver_pending(lane="mail") == {DeliveryStatus.FAILED: 1}

        assert len(seen) == 1
        assert len(_given_back("tests.throttled")) == 2


def test_a_deferral_is_reported_to_whoever_dispatched_it(order: OrderPlaced) -> None:
    """With its lane and the destination's own delay, not a jittered one."""
    paused: list[tuple[str, float]] = []
    with receiver_registered(_throttled_mail([])):
        _fire(order)
        [row_id] = claim_batch(
            worker_id="w1",
            now=django_timezone.now(),
            lease=timedelta(minutes=5),
            limit=10,
            lane="mail",
        )
        outcome = dispatch_one(
            row_id, worker_id="w1", on_deferral=lambda lane, s: paused.append((lane, s))
        )

    assert outcome == DeliveryStatus.FAILED
    assert paused == [("mail", 30.0)]


def test_a_deferral_this_worker_could_not_record_pauses_nothing(
    order: OrderPlaced, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A worker that lost the row has no say: the current holder decides its lane."""
    paused: list[tuple[str, float]] = []
    with receiver_registered(_throttled_mail([])):
        _fire(order)
        [row_id] = claim_batch(
            worker_id="w1",
            now=django_timezone.now(),
            lease=timedelta(minutes=5),
            limit=10,
            lane="mail",
        )
        monkeypatch.setattr(Fence, "write", lambda self, **fields: None)
        outcome = dispatch_one(
            row_id, worker_id="w1", on_deferral=lambda lane, s: paused.append((lane, s))
        )

    assert outcome is None
    assert paused == []


def _claimed(lane: str) -> int:
    [row_id] = claim_batch(
        worker_id="w1",
        now=django_timezone.now(),
        lease=timedelta(minutes=5),
        limit=10,
        lane=lane,
    )
    return row_id


def test_a_deferral_run_directly_is_recorded_and_pauses_nothing(order: OrderPlaced) -> None:
    """deliver_one holds no batch, so a deferral has nothing to hand back."""
    with receiver_registered(_throttled_mail([])):
        _fire(order)
        row_id = _claimed("mail")

        assert deliver_one(row_id, worker_id="w1") == DeliveryStatus.FAILED

    row = DeliveryRecord.objects.get(pk=row_id)
    assert (row.status, row.attempts) == (DeliveryStatus.FAILED, 0)


def test_a_deferral_inside_a_task_is_recorded(order: OrderPlaced) -> None:
    """A task runs deliver_one with its message's claim and no batch: nothing to pause."""
    with receiver_registered(_throttled_mail([])):
        _fire(order)
        row_id = _claimed("mail")
        row = DeliveryRecord.objects.get(pk=row_id)

        outcome = deliver_one(
            row_id, claimed_by=row.claimed_by, claimed_at=row.claimed_at.isoformat()
        )

    assert outcome == DeliveryStatus.FAILED
    row.refresh_from_db()
    assert (row.status, row.attempts) == (DeliveryStatus.FAILED, 0)


def test_a_give_up_this_worker_could_not_record_tells_on_failure_nothing(
    order: OrderPlaced, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The worker holding the row records the outcome, so the hook is told once."""
    heard: list[object] = []
    bounded = dataclasses.replace(_throttled_mail([]), on_failure=heard.append)
    with receiver_registered(bounded):
        _fire(order)
        EventRecord.objects.update(recorded_at=django_timezone.now() - timedelta(days=2))
        row_id = _claimed("mail")
        monkeypatch.setattr(Fence, "write", lambda self, **fields: None)

        assert deliver_one(row_id, worker_id="w1") is None

    assert heard == []


def test_deliver_pending_refuses_a_lane_nobody_declared(order: OrderPlaced) -> None:
    with pytest.raises(ValueError, match="No receiver is declared in lane 'mial'"):
        deliver_pending(lane="mial")


def test_deliver_pending_claims_in_batches_of_the_size_it_is_given(
    order: OrderPlaced, record: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Overrides BATCH_SIZE for claims alone; no limit still drains everything."""
    limits: list[int] = []
    real = deliver_pending_module.claim_batch

    def spy(**kwargs: Any) -> list[int]:
        limits.append(kwargs["limit"])
        return real(**kwargs)

    monkeypatch.setattr(deliver_pending_module, "claim_batch", spy)
    _fire(order)

    assert deliver_pending(batch_size=1) == {DeliveryStatus.SUCCEEDED: 2}
    assert limits == [1, 1, 1]


def test_a_limit_and_a_batch_size_together_are_refused(
    order: OrderPlaced, record: list[str]
) -> None:
    """A limit sizes each claim as the lane's share, so a small batch stays small."""
    _fire(order)

    with pytest.raises(ValueError, match="limit=100 sizes each claim as its lane.s share of it"):
        deliver_pending(limit=100, batch_size=5)
    assert deliver_pending(limit=1) == {DeliveryStatus.SUCCEEDED: 1}
    assert deliver_pending(batch_size=5) == {DeliveryStatus.SUCCEEDED: 1}


@pytest.mark.parametrize("size", [0, -1])
def test_deliver_pending_refuses_a_batch_that_claims_nothing(size: int) -> None:
    """A batch of zero claims nothing, so a relay sized that way idles forever."""
    with pytest.raises(ValueError, match="batch_size must be positive"):
        deliver_pending(batch_size=size)


# A task backend the relay hands rows to, recorded at module level because
# settings name it by dotted path and the package builds the instance.
_ENQUEUED: list[int] = []


class _QueueingBackend:
    """Enqueues and runs nothing, as a real queue does until a worker takes the
    message. Past five messages it raises a BaseException, which nothing in the
    relay catches, so a pass that keeps re-enqueueing fails rather than hangs."""

    def enqueue(self, *args: object, **kwargs: object) -> None:
        _ENQUEUED.append(int(args[0]))
        if len(_ENQUEUED) > 5:
            raise _Runaway("the pass kept handing the same row to the queue")


class _ImmediateBackend(_QueueingBackend):
    """Runs the task body inside ``enqueue``, as django.tasks' immediate backend
    and Celery's eager mode do."""

    def enqueue(self, *args: object, **kwargs: object) -> None:
        super().enqueue(*args, **kwargs)
        deliver_delivery(*args, **kwargs)


@contextmanager
def _task_site(settings: Any, backend: type, func: Any, **declaration: Any) -> Iterator[None]:
    """``func`` declared ``site="task"`` for ``Unheard``, handed to ``backend``."""
    _ENQUEUED.clear()
    settings.DJANGO_DOMAIN_EVENTS = {"TASK_BACKEND": f"{__name__}.{backend.__name__}"}
    receiver(Unheard, key="probe.task_site", site="task", **declaration)(func)
    try:
        with transaction.atomic():
            fire(Unheard(value=1))
        yield
    finally:
        registry._receivers.pop("probe.task_site", None)


def test_a_drain_told_a_later_time_hands_a_task_row_to_the_queue_once(settings) -> None:
    """Without excluding handed-off rows, a later claim re-enqueues them forever."""
    with _task_site(settings, _QueueingBackend, lambda event: None):
        counts = drain_outbox(now=django_timezone.now() + timedelta(days=7))

    assert (counts, _ENQUEUED) == ({}, [_delivery_id("probe.task_site")])
    assert _delivery("probe.task_site").status == DeliveryStatus.CLAIMED


def test_a_task_answering_not_yet_under_a_drain_told_a_later_time_runs_once(settings) -> None:
    """A task reschedules its row where the pass cannot see it, so the pass reads it."""

    def always_later(event: Unheard) -> None:
        raise NotYet(django_timezone.now() + timedelta(hours=1))

    with _task_site(settings, _ImmediateBackend, always_later):
        counts = drain_outbox(now=django_timezone.now() + timedelta(days=7))

    row = _delivery("probe.task_site")
    assert (counts, len(_ENQUEUED)) == ({}, 1)
    assert (row.status, row.attempts) == (DeliveryStatus.PENDING, 0)


def test_a_task_that_failed_inside_the_hand_off_is_retried_within_the_drain(settings) -> None:
    """Only a row the hand-off left owed and unfailed is set aside."""

    def broken(event: Unheard) -> None:
        raise RuntimeError("down")

    with _task_site(settings, _ImmediateBackend, broken, max_attempts=2):
        counts = drain_outbox(now=django_timezone.now() + timedelta(days=7))

    row = _delivery("probe.task_site")
    assert (row.status, row.attempts, len(_ENQUEUED)) == (DeliveryStatus.DEAD, 2, 2)
    assert counts == {}


def _spy_on_set_aside(monkeypatch: pytest.MonkeyPatch) -> tuple[list[int], list[set[int]]]:
    """Record every read-back and every ``exclude_ids`` a pass hands its claims."""
    read_back: list[int] = []
    exclusions: list[set[int]] = []
    real_claim = deliver_pending_module.claim_batch

    def spy_claim(**kwargs: Any) -> list[int]:
        exclusions.append(set(kwargs["exclude_ids"]))
        return real_claim(**kwargs)

    monkeypatch.setattr(
        deliver_pending_module, "_left_unfinished", lambda pk: read_back.append(pk) or False
    )
    monkeypatch.setattr(deliver_pending_module, "claim_batch", spy_claim)
    return read_back, exclusions


def test_a_task_row_on_the_real_clock_is_not_read_back_or_excluded(
    settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The set-aside exists for a now beyond the real clock."""
    read_back, exclusions = _spy_on_set_aside(monkeypatch)

    with _task_site(settings, _QueueingBackend, lambda event: None):
        deliver_pending(worker_id="w")

    assert (read_back, exclusions) == ([], [set(), set()])
    assert _delivery("probe.task_site").status == DeliveryStatus.CLAIMED


def test_a_row_rescheduled_in_place_on_the_real_clock_is_not_excluded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The other arm of the same conjunct: a row answering NotYet reports PENDING."""
    read_back, exclusions = _spy_on_set_aside(monkeypatch)

    def always_later(event: Unheard) -> None:
        raise NotYet(django_timezone.now() + timedelta(hours=1))

    receiver(Unheard, key="probe.in_place")(always_later)
    try:
        with transaction.atomic():
            fire(Unheard(value=1))
        deliver_pending(worker_id="w")
    finally:
        registry._receivers.pop("probe.in_place", None)

    assert (read_back, exclusions) == ([], [set(), set()])
    assert _delivery("probe.in_place").status == DeliveryStatus.PENDING


def _task_row() -> tuple[str, int]:
    return DeliveryRecord.objects.values_list("status", "attempts").get(
        receiver_key="probe.task_site"
    )


def test_a_drain_told_the_same_later_time_never_spends_a_queued_rows_attempt(settings) -> None:
    """Each call's now reads the lease the previous hand-off stamped as lapsed."""
    later = django_timezone.now() + timedelta(days=2)
    with _task_site(settings, _QueueingBackend, lambda event: None, max_attempts=2):
        rows = []
        for _ in range(3):
            drain_outbox(now=later)
            rows.append(_task_row())

    assert rows == [(DeliveryStatus.CLAIMED, 0)] * 3
    assert len(_ENQUEUED) == 3


def test_a_drain_told_a_later_time_after_a_real_clock_one_spends_nothing(settings) -> None:
    """The test-helper shape: drain now, then move forward past the hand-off's lease."""
    with _task_site(settings, _QueueingBackend, lambda event: None, max_attempts=1):
        drain_outbox()
        drain_outbox(now=django_timezone.now() + timedelta(hours=48))

    assert _task_row() == (DeliveryStatus.CLAIMED, 0)
    assert len(_ENQUEUED) == 2


def test_a_real_clock_pass_dead_letters_a_lapse_at_its_last_attempt() -> None:
    seen: list[DeliveryFailure] = []
    receiver(Unheard, key="probe.lapsed", max_attempts=1, on_failure=seen.append)(
        lambda event: None
    )
    try:
        with transaction.atomic():
            fire(Unheard(value=1))
        moment = django_timezone.now()
        DeliveryRecord.objects.filter(receiver_key="probe.lapsed").update(
            status=DeliveryStatus.CLAIMED,
            claimed_by="dead",
            claimed_at=moment - timedelta(hours=1),
            lease_expires_at=moment - timedelta(minutes=30),
        )
        deliver_pending(worker_id="w")
    finally:
        registry._receivers.pop("probe.lapsed", None)

    row = _delivery("probe.lapsed")
    assert (row.status, row.attempts) == (DeliveryStatus.DEAD, 1)
    assert [(f.status, f.attempt) for f in seen] == [(DeliveryStatus.DEAD, 1)]


def test_give_up_after_measures_a_scheduled_row_from_its_due_time(order: OrderPlaced) -> None:
    """A scheduled row is owed from its due time, not from its event's recording."""
    entry = dataclasses.replace(_throttled_mail([]), due=timedelta(days=3))
    with receiver_registered(entry):
        _fire(order)
        back = timedelta(days=3, minutes=1)
        row = _delivery("tests.throttled")
        EventRecord.objects.filter(pk=row.event.pk).update(
            recorded_at=row.event.recorded_at - timedelta(days=3)
        )
        DeliveryRecord.objects.filter(pk=row.pk).update(
            available_at=row.available_at - back, due_at=row.due_at - back
        )

        deliver_pending(worker_id="w1")

    row = _delivery("tests.throttled")
    assert (row.status, row.attempts) == (DeliveryStatus.FAILED, 0)


def test_a_row_delivered_in_place_is_never_read_back(
    order: OrderPlaced, record: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only a row returned with no outcome, one handed to a task backend, is read back."""
    read_back: list[int] = []
    monkeypatch.setattr(deliver_pending_module, "_left_unfinished", read_back.append)
    _fire(order)

    deliver_pending(worker_id="w1", now=django_timezone.now())

    assert read_back == []


@contextmanager
def _on_failure_recorded(key: str) -> Iterator[list[object]]:
    """Give one receiver an ``on_failure`` that keeps what it is told."""
    entry = registry.receiver_for_key(key)
    seen: list[object] = []
    object.__setattr__(entry, "on_failure", seen.append)
    try:
        yield seen
    finally:
        object.__setattr__(entry, "on_failure", None)


def _raise_broker_down() -> None:
    raise RuntimeError("broker down")


def test_an_on_commit_callback_raising_after_the_acknowledgement_leaves_the_success(
    order: OrderPlaced, caplog: pytest.LogCaptureFixture
) -> None:
    """An on-commit callback that raises leaves atomic() after the acknowledgement."""
    _fire(order)
    runs: list[int] = []

    def enqueue_on_commit(evt: OrderPlaced) -> None:
        runs.append(evt.order_id)
        transaction.on_commit(_raise_broker_down)

    with (
        receiver_replaced("testapp.durable_receiver", enqueue_on_commit),
        _on_failure_recorded("testapp.durable_receiver") as failures,
    ):
        deliver_pending()
        row = _delivery("testapp.durable_receiver")
        assert (row.status, row.attempts, row.last_error) == (DeliveryStatus.SUCCEEDED, 1, "")
        assert row.succeeded_at is not None
        deliver_pending(ignore_backoff=True)

    assert runs == [7]
    assert failures == []
    logged = [r for r in caplog.records if "an on-commit callback raised" in r.getMessage()]
    assert [r.levelno for r in logged] == [logging.ERROR]
    assert "broker down" in caplog.text, "with the callback's traceback"


@pytest.mark.parametrize(
    "verdict",
    [
        pytest.param(lambda: NotYet(django_timezone.now() + timedelta(hours=1)), id="not-yet"),
        pytest.param(lambda: RetryAfter(30, counts=False), id="retry-after-not-counting"),
    ],
)
def test_a_verdict_raised_by_an_on_commit_callback_is_not_read_as_one(
    order: OrderPlaced, verdict: Any
) -> None:
    """A check below those branches lets a callback reschedule a committed success."""
    _fire(order)

    def raise_verdict() -> None:
        raise verdict()

    def defer_on_commit(evt: OrderPlaced) -> None:
        transaction.on_commit(raise_verdict)

    with receiver_replaced("testapp.durable_receiver", defer_on_commit):
        assert deliver_one(_delivery_id("testapp.durable_receiver")) is DeliveryStatus.SUCCEEDED

    row = _delivery("testapp.durable_receiver")
    assert (row.status, row.attempts, row.last_error) == (DeliveryStatus.SUCCEEDED, 1, "")


def test_a_write_refused_at_commit_is_still_a_failure(order: OrderPlaced) -> None:
    """Success is told by the commit, not the acknowledgement's write."""
    if connection.vendor == "mysql":
        pytest.skip("MySQL has no deferred constraints, so nothing is refused at COMMIT")
    _fire(order)
    finished: list[bool] = []

    def write_a_dangling_reference(evt: OrderPlaced) -> None:
        EventRecord.objects.create(
            name="probe.Dangling",
            version=1,
            payload={},
            occurred_at=django_timezone.now(),
            actor_id=987654,
        )
        finished.append(True)

    with receiver_replaced("testapp.durable_receiver", write_a_dangling_reference):
        assert deliver_one(_delivery_id("testapp.durable_receiver")) is DeliveryStatus.FAILED

    assert finished == [True], "the receiver returned, so the refusal came at COMMIT"
    row = _delivery("testapp.durable_receiver")
    assert (row.status, row.attempts) == (DeliveryStatus.FAILED, 1)
    assert "IntegrityError" in row.last_error
    assert not EventRecord.objects.filter(name="probe.Dangling").exists()


def _short_lease_receiver() -> RegisteredReceiver:
    return RegisteredReceiver(
        key="tests.short_lease",
        event_class=Unheard,
        func=lambda evt: None,
        mode=DeliveryMode.DURABLE,
        takes_context=False,
        max_attempts=5,
        eager=False,
        site="lease",
        lease_seconds=60,
    )


def _run_short_lease(
    monkeypatch: pytest.MonkeyPatch, *, run_for: float, lease_seconds: int = 60
) -> list[logging.LogRecord]:
    """Deliver, on a 60 s claim, a receiver whose run the clock sees as ``run_for`` s long."""
    entry = dataclasses.replace(_short_lease_receiver(), lease_seconds=lease_seconds)
    skew = {"seconds": 0.0}
    real_now = django_timezone.now
    monkeypatch.setattr(
        django_timezone, "now", lambda: real_now() + timedelta(seconds=skew["seconds"])
    )
    seen: list[logging.LogRecord] = []

    class _Capture(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            seen.append(record)

    handler = _Capture(level=logging.INFO)
    delivery_logger.addHandler(handler)
    try:
        with receiver_registered(
            dataclasses.replace(entry, func=lambda evt: skew.update(seconds=run_for))
        ):
            with transaction.atomic():
                fire(Unheard(value=1))
            row = DeliveryRecord.objects.get(receiver_key=entry.key)
            claim_batch(worker_id="w1", now=real_now(), lease=timedelta(seconds=60), limit=10)
            assert deliver_one(row.pk, worker_id="w1") == DeliveryStatus.SUCCEEDED
    finally:
        delivery_logger.removeHandler(handler)
    return [r for r in seen if r.levelno >= logging.WARNING]


def test_a_receiver_that_finishes_past_its_lease_and_still_owns_the_row_warns_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Another relay could have claimed the row meanwhile; the outcome stands."""
    warnings = _run_short_lease(monkeypatch, run_for=90.0)

    assert len(warnings) == 1
    text = warnings[0].getMessage()
    assert "worker w1" in text
    assert "tests.short_lease" in text
    assert re.search(r"finished delivery \d+ ", text)
    assert re.search(r"(2\d|3\d)\.\d s past its lease", text)
    assert "lease_seconds=" in text


def test_a_receiver_that_finishes_inside_its_lease_logs_no_warning(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert _run_short_lease(monkeypatch, run_for=10.0) == []


def test_an_overrun_is_measured_against_the_lease_the_row_was_extended_to(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert _run_short_lease(monkeypatch, run_for=90.0, lease_seconds=600) == []
