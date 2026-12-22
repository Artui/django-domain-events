from __future__ import annotations

import logging
from collections.abc import Callable, Collection, Mapping
from datetime import UTC, datetime
from math import inf
from typing import Any

from django.db import Error

from django_domain_events.declaration.registry import registry
from django_domain_events.delivery.run_to_completion import run_to_completion
from django_domain_events.settings.setting import setting
from django_domain_events.types.delivery_failure import DeliveryFailure
from django_domain_events.types.delivery_status import DeliveryStatus
from django_domain_events.types.registered_receiver import RegisteredReceiver

# One logger for every module a delivery runs through: docs/delivery.md names it to operators.
delivery_logger = logging.getLogger("django_domain_events.delivery.deliver")

CHANNEL = "django_domain_events"

OnDeferral = Callable[[str, float], None]
"""Told the lane and the requested delay, in seconds, of a deferral that did
not count and was recorded. The relay pauses that lane on hearing it."""


def claim_size(batch_size: int | None, *, name: str = "batch_size") -> int:
    """The rows one claim takes: ``batch_size`` if given, else ``BATCH_SIZE``."""
    if batch_size is None:
        return setting("BATCH_SIZE")
    if batch_size < 1:
        raise ValueError(f"{name} must be positive, got {batch_size}")
    return batch_size


def served_lanes(lane: str | Collection[str] | None) -> tuple[str, ...] | None:
    """The lanes a relay serves, validated and sorted, or None for every lane."""
    if lane is None:
        return None
    members = [lane] if isinstance(lane, str) else list(lane)
    if not members:
        raise ValueError(
            "lane is an empty collection, which serves no lane: name at least one, "
            "or pass None for every lane."
        )
    for member in members:
        if not isinstance(member, str):
            raise ValueError(f"A lane is named by a str, got {member!r}.")
        registry.require_lane(member)
    return tuple(sorted(set(members)))


def lane_claim_sizes(
    lanes: tuple[str, ...] | None,
    *,
    batch_size: int | None,
    lane_batch_sizes: Mapping[str, int] | None,
) -> Callable[[str], int]:
    """How many rows a claim of each lane takes, resolved once at start."""
    default = claim_size(batch_size)
    served = registry.lanes() if lanes is None else lanes
    overrides: dict[str, int] = {}
    for name, size in sorted((lane_batch_sizes or {}).items()):
        if name not in served:
            raise ValueError(
                f"lane_batch_sizes names lane {name!r}, which is not served here. "
                f"Served lanes: {', '.join(served)}."
            )
        overrides[name] = claim_size(size, name=f"lane_batch_sizes[{name!r}]")
    return lambda name: overrides.get(name, default)


def lane_threads(
    lanes: tuple[str, ...] | None,
    *,
    lane_concurrency: Mapping[str, int] | None,
    lane_rates: Mapping[str, float] | None,
    batch_size: int | None,
    lane_batch_sizes: Mapping[str, int] | None,
) -> tuple[str, int, float | None] | None:
    """A relay's one threaded lane, its workers and its rate, or None for today's loop."""
    served = registry.lanes() if lanes is None else lanes
    workers: dict[str, int] = {}
    rates: dict[str, float] = {}
    for name, count in sorted((lane_concurrency or {}).items()):
        _require_served("lane_concurrency", name, served)
        if isinstance(count, bool) or not isinstance(count, int) or count < 1:
            raise ValueError(f"lane_concurrency[{name!r}] must be a positive int, got {count!r}")
        workers[name] = count
    for name, rate in sorted((lane_rates or {}).items()):
        _require_served("lane_rates", name, served)
        if isinstance(rate, bool) or not isinstance(rate, (int, float)) or not 0 < rate < inf:
            raise ValueError(f"lane_rates[{name!r}] must be a finite number above 0, got {rate!r}")
        rates[name] = float(rate)
    threaded = sorted({name for name, count in workers.items() if count > 1} | rates.keys())
    if not threaded:
        return None
    if len(served) > 1:
        raise ValueError(
            f"Lane {threaded[0]!r} has worker threads or a rate, which a relay serving "
            f"several lanes cannot give it: serve that lane alone."
        )
    if batch_size is not None or lane_batch_sizes:
        raise ValueError(
            f"Lane {threaded[0]!r} has worker threads or a rate, so its claims are sized "
            f"by its free workers: drop batch_size and lane_batch_sizes."
        )
    return threaded[0], workers.get(threaded[0], 1), rates.get(threaded[0])


def _require_served(kwarg: str, name: str, served: Collection[str]) -> None:
    """Refuse a per-lane setting for a lane this relay does not serve."""
    if name not in served:
        raise ValueError(
            f"{kwarg} names lane {name!r}, which is not served here. "
            f"Served lanes: {', '.join(served)}."
        )


def close_after(exc: Exception, connection: Any, worker_id: str, log: logging.Logger) -> None:
    """Close ``connection`` if ``exc`` came from the database; raw driver errors count too."""
    if not isinstance(exc, (Error, connection.Database.Error)):
        return
    try:
        connection.close()
    except Exception:
        log.exception("relay %s could not close its connection", worker_id)


def require_worker_id(worker_id: str) -> None:
    """Refuse a worker id wider than the columns a claim and a lane's pause store it in."""
    from django_domain_events.models.delivery_record import DeliveryRecord  # noqa: PLC0415 - needs the app registry
    from django_domain_events.models.lane_pause_record import LanePauseRecord  # noqa: PLC0415 - needs the app registry

    widths = (
        DeliveryRecord.claimed_by.field.max_length,
        LanePauseRecord.worker_id.field.max_length,
    )
    limit = min(width for width in widths if width is not None)
    if len(worker_id) > limit:
        raise ValueError(
            f"worker_id of {len(worker_id)} characters; the limit is {limit}, the width of "
            f"the columns a claim and a lane's pause store it in, the pause's one indexed. A "
            f"longer one is rejected by the database on Postgres at the first claim and "
            f"stored whole on SQLite. Shorten the worker_id."
        )


def lane_pauses(lanes: Collection[str], moment: datetime) -> dict[str, datetime]:
    """The latest pause of each of ``lanes`` still unexpired at ``moment``, by any writer."""
    from django_domain_events.models.lane_pause_record import LanePauseRecord  # noqa: PLC0415 - needs the app registry

    held: dict[str, datetime] = {}
    rows = LanePauseRecord.objects.filter(until__gt=moment, lane__in=sorted(lanes))
    for lane, until in rows.values_list("lane", "until"):
        held[lane] = max(until, held.get(lane, until))
    return held


def driver_listens() -> bool:
    """Whether Django's Postgres backend loaded psycopg 3, the driver the wake listens through."""
    from django.db.backends.postgresql import psycopg_any  # noqa: PLC0415 - needs a Postgres driver

    return psycopg_any.is_psycopg3


def lease_seconds(receiver: RegisteredReceiver | None) -> int:
    """The lease this receiver's delivery needs: its own, or ``LEASE_SECONDS``."""
    if receiver is None or receiver.lease_seconds is None:
        return setting("LEASE_SECONDS")
    return receiver.lease_seconds


def wake_supported(supported: bool | None, connection: Any) -> bool:
    """Whether this process notifies and listens at all."""
    if supported is not None:
        return supported
    return connection.vendor == "postgresql" and setting("WAKE") == "notify" and driver_listens()


# Strictly before any moment a claim can be made at, on any worker's clock. The
# claim's lapsed-lease arm is a strict ``lease_expires_at < now``, so a lease
# ended "now" is still held by a claim made in the same instant - which a test
# with a frozen clock, or a worker on a clock a little behind this one, is. The
# epoch also reads as what it is in an admin listing: not a lease that ran out,
# but one that was given back, and the claim spends no attempt re-claiming it.
# Aware, and converted where it is written: a project on ``USE_TZ = False``
# stores naive local time, and SQLite refuses an aware value there
# (``test_handing_back_writes_a_lease_the_backend_accepts``).
GIVEN_BACK = datetime(1970, 1, 1, tzinfo=UTC)


def report_failure(
    row: Any, *, status: DeliveryStatus, attempt: int, error: str, error_type: str | None
) -> None:
    """Log a failed attempt this worker recorded, then tell its receiver."""
    log_failure(row, status=status, attempt=attempt, error_type=error_type)
    notify_failure(row, status=status, attempt=attempt, error=error)


def log_failure(row: Any, *, status: DeliveryStatus, attempt: int, error_type: str | None) -> None:
    """The one warning line a failed attempt writes, in one shape everywhere."""
    delivery_logger.warning(
        "receiver %s failed delivery %s on attempt %s with %s; the row is %s",
        row.receiver_key,
        row.pk,
        attempt,
        error_type if error_type is not None else "no exception",
        status,
    )


def notify_failure(row: Any, *, status: DeliveryStatus, attempt: int, error: str) -> None:
    """Tell the receiver its attempt failed."""
    receiver = registry.receiver_for_key(row.receiver_key)
    if receiver is None or receiver.on_failure is None:
        return
    try:
        run_to_completion(
            receiver.on_failure,
            DeliveryFailure(
                delivery_id=row.pk,
                event_id=row.event_id,
                event_name=row.event.name,
                receiver_key=row.receiver_key,
                attempt=attempt,
                status=status,
                error=error,
                target=row.target,
            ),
        )
    except Exception:
        delivery_logger.exception(
            "on_failure hook for receiver %s raised while recording delivery %s; "
            "the delivery row is correct and the hook's record is lost",
            row.receiver_key,
            row.pk,
        )
