from __future__ import annotations

import threading
import time as time_module
from collections.abc import Callable
from typing import Any

from django.db import connections

from django_domain_events.delivery.utils import CHANNEL, wake_supported
from django_domain_events.delivery.write_alias import write_alias
from django_domain_events.settings.setting import setting

# When this process last sent a NOTIFY, per database alias: a relay listens on
# one database, so a NOTIFY on ``default`` says nothing to the relay on
# ``events`` and must not stand in for it. Process state, so tests reset it.
_last_sent: dict[str, float] = {}
_lock = threading.Lock()


def notify_relay(
    *,
    supported: bool | None = None,
    connection: Any | None = None,
    clock: Callable[[], float] = time_module.monotonic,
) -> None:
    """Tell a listening relay that something is owed.

    Fire-and-forget: a notification sent while nobody is listening is simply
    lost, which is why the relay's poll stays as the floor rather than being
    replaced by this. It removes latency and never carries the obligation - the
    delivery row does.

    Sends nothing under ``WAKE = "poll"``, and at most one per
    ``NOTIFY_COALESCE_SECONDS`` per database from this process. Skipping one is
    safe for the same reason losing one is: a single wake makes the relay claim
    everything due, and the poll picks up whatever the skipped one announced.
    ``clock`` is injected, as ``wait_for_work`` takes its ``sleep``, so a test moves time rather
    than waiting for it.
    """
    connection = connection or connections[write_alias()]
    if not wake_supported(supported, connection):
        return
    if _coalesced(connection, clock):
        return
    with connection.cursor() as cursor:
        cursor.execute(f'NOTIFY "{CHANNEL}"')


def _coalesced(connection: Any, clock: Callable[[], float]) -> bool:
    """Whether a NOTIFY went out too recently for this one to add anything."""
    interval = setting("NOTIFY_COALESCE_SECONDS")
    alias = connection.alias
    with _lock:
        now = clock()
        last = _last_sent.get(alias)
        if last is not None and now - last < interval:
            return True
        _last_sent[alias] = now
    return False
