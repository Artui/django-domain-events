from __future__ import annotations

import logging
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar

from django_domain_events import DeliveryContext

current_delivery: ContextVar[str] = ContextVar("current_delivery", default="-")


@contextmanager
def delivery_log_context(ctx: DeliveryContext) -> Iterator[None]:
    """Set the ids for the length of one attempt, and put back what was there."""
    token = current_delivery.set(f"delivery={ctx.delivery_id} receiver={ctx.receiver_key}")
    try:
        yield
    finally:
        current_delivery.reset(token)


@contextmanager
def tracer_that_is_down(ctx: DeliveryContext) -> Iterator[None]:
    """A hook that cannot be entered: the attempt fails, and the receiver does not run."""
    raise ConnectionError("the tracing collector is unreachable")
    yield


class DeliveryLogFilter(logging.Filter):
    """Stamp each record with the delivery it was logged inside, or ``-``."""

    def filter(self, record: logging.LogRecord) -> bool:
        record.delivery = current_delivery.get()
        return True
