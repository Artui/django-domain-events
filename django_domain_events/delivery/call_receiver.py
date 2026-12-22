from __future__ import annotations

from collections.abc import Callable
from typing import Any

from django_domain_events.delivery.run_to_completion import run_to_completion
from django_domain_events.types.delivery_context import DeliveryContext


def call_receiver(
    func: Callable[..., Any], takes_context: bool, event: object, context: DeliveryContext
) -> None:
    """Invoke a receiver with the arity its declaration promised, to completion."""
    run_to_completion(func, *((event, context) if takes_context else (event,)))
