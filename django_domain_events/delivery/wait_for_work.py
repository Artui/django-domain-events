from __future__ import annotations

import time as time_module
from collections.abc import Callable
from typing import Any

from django.db import connections

from django_domain_events.delivery.utils import CHANNEL, wake_supported
from django_domain_events.delivery.write_alias import write_alias


def wait_for_work(
    timeout: float,
    *,
    supported: bool | None = None,
    sleep: Callable[[float], None] = time_module.sleep,
    connection: Any | None = None,
) -> bool:
    """Block until a notification arrives or ``timeout`` elapses."""
    connection = connection or connections[write_alias()]
    if not wake_supported(supported, connection):
        sleep(timeout)
        return False
    return _wait_on(connection, timeout)


def _wait_on(connection: Any, timeout: float) -> bool:
    """Listen on the channel and wait for one notification."""
    with connection.cursor() as cursor:
        cursor.execute(f'LISTEN "{CHANNEL}"')
    driver = connection.connection
    woken = False
    for _ in driver.notifies(timeout=timeout, stop_after=1):
        woken = True
    if woken:
        for _ in driver.notifies(timeout=0):
            ...
    return woken
