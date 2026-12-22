from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from django.db.models import F
from django.utils import timezone

from django_domain_events import (
    DURABLE,
    INLINE,
    ON_COMMIT,
    AnyEvent,
    DeliveryContext,
    Moot,
    NotYet,
    PermanentFailure,
    Retention,
    RetryAfter,
    event,
    fire,
    receiver,
)
from shop.models import (
    Order,
    PartnerNotice,
    PartnerSubscription,
    Reservation,
    SentEmail,
    StockLevel,
)

logger = logging.getLogger(__name__)


@event(name="shop.OrderPlaced", version=2)
@dataclass(frozen=True, slots=True)
class OrderPlaced:
    """Version 2 added `currency` with no default, so a v1 row needs `upgrade` to decode."""

    order_id: int
    sku: str
    quantity: int
    total_cents: int
    currency: str

    @staticmethod
    def upgrade(payload: dict[str, Any], from_version: int) -> dict[str, Any]:
        # The shop only ever sold in euros before v2 introduced the column.
        return {**payload, "currency": "EUR"}


@event(name="shop.OrderCancelled")
@dataclass(frozen=True, slots=True)
class OrderCancelled:
    order_id: int
    reason: str


@event(name="shop.StockReserved", retention=Retention.SUCCEEDED)
@dataclass(frozen=True, slots=True)
class StockReserved:
    """Bookkeeping between two of our own steps, worth nothing once delivered."""

    order_id: int
    sku: str
    quantity: int


@event(name="shop.ParcelDispatched")
@dataclass(frozen=True, slots=True)
class ParcelDispatched:
    """The parcel left the warehouse, and three outside systems want to know."""

    order_id: int
    carrier: str


@event(name="shop.InvoiceSent")
@dataclass(frozen=True, slots=True)
class InvoiceSent:
    """The billing system sent an invoice, at the `occurred_at` that `due=` counts from."""

    order_id: int


@event(name="shop.OrderDelivered")
@dataclass(frozen=True, slots=True)
class OrderDelivered:
    """The carrier confirmed the parcel arrived, so the customer can review it."""

    order_id: int


@receiver(OrderPlaced, mode=INLINE)
def refuse_orders_we_cannot_fill(evt: OrderPlaced) -> None:
    """INLINE, the only mode that may veto the sale: raising here rolls the order back."""
    level = StockLevel.objects.select_for_update().get(sku=evt.sku)
    if level.available < evt.quantity:
        raise ValueError(f"only {level.available} of {evt.sku} left, wanted {evt.quantity}")


@receiver(OrderPlaced, mode=DURABLE, key="shop.reserve_stock")
def reserve_stock(evt: OrderPlaced) -> None:
    """DURABLE, touching only this database, so its write and acknowledgement commit together."""
    order = Order.objects.get(pk=evt.order_id)
    Reservation.objects.get_or_create(order=order, defaults={"quantity": evt.quantity})
    logger.info("reserved %s of %s for order %s", evt.quantity, evt.sku, evt.order_id)
    StockLevel.objects.filter(sku=evt.sku).update(available=F("available") - evt.quantity)
    fire(StockReserved(order_id=evt.order_id, sku=evt.sku, quantity=evt.quantity))


@receiver(
    OrderPlaced,
    mode=DURABLE,
    eager=True,
    key="shop.email_receipt",
    max_attempts=10,
    backoff_base_seconds=120,
    backoff_cap_seconds=1800,
    lane="mail",
)
def email_receipt(evt: OrderPlaced) -> None:
    """`eager=True` for latency, and a retry curve that outlasts an hour's mail outage."""
    order = Order.objects.get(pk=evt.order_id)
    SentEmail.objects.create(
        to=order.customer.email or "nobody@example.com",
        subject=f"Your order of {evt.quantity} x {evt.sku}",
    )


@receiver(OrderPlaced, mode=DURABLE, takes_context=True, key="shop.audit", lease_seconds=900)
def write_audit_trail(evt: OrderPlaced, ctx: DeliveryContext) -> None:
    """`takes_context` for the attribution on the row, and a long lease because it is slow."""
    print(
        f"      audit: {ctx.event_name} by {ctx.actor_key} scope={ctx.scope} attempt={ctx.attempt}"
    )


@receiver(OrderPlaced, mode=ON_COMMIT, key="shop.warm_cache")
def warm_cache(evt: OrderPlaced) -> None:
    """ON_COMMIT: best effort, no row, no retry, for work that is pure optimisation."""


@receiver(StockReserved, mode=DURABLE, key="shop.notify_warehouse")
def notify_warehouse(evt: StockReserved) -> None:
    """Second hop: the log records which order caused it, with no id passed around."""


@receiver(OrderCancelled, mode=DURABLE, key="shop.release_stock")
def release_stock(evt: OrderCancelled) -> None:
    order = Order.objects.get(pk=evt.order_id)
    reservation = Reservation.objects.filter(order=order).first()
    if reservation is not None:
        StockLevel.objects.filter(sku=order.sku).update(
            available=F("available") + reservation.quantity
        )
        reservation.delete()


@receiver(OrderCancelled, mode=DURABLE, key="shop.refund")
def refund(evt: OrderCancelled) -> None:
    """Deliberately broken, to show the dead-letter path and the requeue."""
    raise RuntimeError("payment gateway timed out")


@receiver(ParcelDispatched, mode=DURABLE, key="shop.notify_marketplace")
def notify_marketplace(evt: ParcelDispatched) -> None:
    """`PermanentFailure`, because the other side has said it will never accept this."""
    raise PermanentFailure("410 Gone: the marketplace de-listed this shop")


@receiver(ParcelDispatched, mode=DURABLE, key="shop.register_tracking")
def register_tracking(evt: ParcelDispatched) -> None:
    """`RetryAfter`, because the carrier said exactly when to come back."""
    raise RetryAfter(seconds=120, reason="the carrier answered 429 with Retry-After: 120")


@receiver(ParcelDispatched, mode=DURABLE, key="shop.book_customs_clearance")
def book_customs_clearance(evt: ParcelDispatched) -> None:
    """`RetryAfter` past the ceiling, which the relay caps, logging both numbers."""
    raise RetryAfter(seconds=2 * 86400, reason="the broker is closed for a two-day holiday")


@receiver(
    ParcelDispatched,
    mode=DURABLE,
    key="shop.email_dispatch_notice",
    lane="mail",
    give_up_after=timedelta(days=2),
)
def email_dispatch_notice(evt: ParcelDispatched) -> None:
    """`RetryAfter(counts=False)`: a spent quota is a limit on the provider, not a failure."""
    raise RetryAfter(seconds=3600, reason="the daily sending quota is spent", counts=False)


def partners_subscribed(evt: object, ctx: DeliveryContext) -> list[str]:
    """The partners that want this event; `fire()` runs this query inside its transaction."""
    return list(
        PartnerSubscription.objects.filter(event_name=ctx.event_name)
        .order_by("partner")
        .values_list("partner", flat=True)
    )


@receiver(
    AnyEvent,
    mode=DURABLE,
    takes_context=True,
    key="shop.forward_to_partners",
    targets=partners_subscribed,
)
def forward_to_partners(evt: object, ctx: DeliveryContext) -> None:
    """`AnyEvent` with `targets=`: a transport, owed every event, once per partner."""
    PartnerNotice.objects.create(
        partner=ctx.target, event_name=ctx.event_name, event_id=ctx.event_id
    )


REMINDER_QUIET_PERIOD = timedelta(days=3)


@receiver(
    InvoiceSent,
    mode=DURABLE,
    key="shop.chase_unpaid_invoice",
    due=timedelta(days=14),
    takes_context=True,
)
def chase_unpaid_invoice(evt: InvoiceSent, ctx: DeliveryContext) -> None:
    """A reminder due in two weeks: moot if cancelled, not yet if we just emailed the customer."""
    order = Order.objects.select_related("customer").get(pk=evt.order_id)
    if order.cancelled:
        raise Moot("the order was cancelled")
    to = order.customer.email or "nobody@example.com"
    last = SentEmail.objects.filter(to=to).order_by("-sent_at").first()
    if last is not None and ctx.due_at is not None:
        quiet_until = last.sent_at + REMINDER_QUIET_PERIOD
        if quiet_until > max(ctx.due_at, timezone.now()):
            raise NotYet(quiet_until, reason="the customer heard from us in the last three days")
    SentEmail.objects.create(to=to, subject=f"Reminder: the invoice for order {order.pk} is unpaid")


@receiver(OrderDelivered, mode=DURABLE, key="shop.ask_for_a_review")
async def ask_for_a_review(evt: OrderDelivered) -> None:
    """`async def`; make a real client in here, since each call's event loop closes after it."""
    order = await Order.objects.select_related("customer").aget(pk=evt.order_id)
    await asyncio.sleep(0)
    await SentEmail.objects.acreate(
        to=order.customer.email or "nobody@example.com",
        subject=f"How was order {order.pk}?",
    )
