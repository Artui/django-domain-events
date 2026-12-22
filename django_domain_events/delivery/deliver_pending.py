from __future__ import annotations

import math
from collections.abc import Collection, Mapping
from datetime import datetime, timedelta

from django.utils import timezone

from django_domain_events.declaration.registry import registry
from django_domain_events.delivery.claim_batch import claim_batch
from django_domain_events.delivery.dispatch_one import dispatch_one
from django_domain_events.delivery.hand_back import hand_back
from django_domain_events.delivery.utils import (
    lane_claim_sizes,
    lane_pauses,
    require_worker_id,
    served_lanes,
)
from django_domain_events.settings.setting import setting
from django_domain_events.types.delivery_status import DeliveryStatus
from django_domain_events.utils import (
    in_project_time,
)


def deliver_pending(
    limit: int | None = None,
    *,
    worker_id: str = "deliver_pending",
    ignore_backoff: bool = False,
    lane: str | Collection[str] | None = None,
    batch_size: int | None = None,
    lane_batch_sizes: Mapping[str, int] | None = None,
    now: datetime | None = None,
) -> dict[DeliveryStatus, int]:
    """Claim and deliver what is owed, and report the outcome.

    ``limit=None`` means everything owed, claimed in batches until none is left;
    a number caps it at that many. Claims go through the same leased path the
    relay uses, so a pass here and a running relay do not hand the same row to
    two receivers - on a backend with row locking. SQLite has none, so two
    concurrent passes there can both take the same row.

    ``lane`` delivers only that lane's rows, as ``run_relay(lane=...)`` claims
    them; ``"default"`` is every row no named lane takes. A ``str`` is one
    lane, and a collection is served as its distinct members; an empty one, a
    member that is not a ``str`` and a member no receiver is declared in are
    refused, as the relay refuses them. None, the default here, is every lane
    the registry declares, which is what this function did before lanes
    existed and what ``drain_outbox`` promises. ``deliver_events --once``
    passes the default lane unless told otherwise, as the relay does.

    The lanes are visited as the relay visits them: in sorted order, one claim
    each, each claimed under its own lease immediately before it is delivered,
    and again in turn until a whole rotation claims nothing
    (``test_a_set_is_served_once_per_lane_in_sorted_order_until_a_rotation_claims_nothing``).
    So a burst in one lane delays another by one of its batches rather than by
    the burst (``test_a_burst_in_one_lane_does_not_hold_back_another_under_every_lane``),
    and ``None`` delivers across lanes in that rotation rather than in one
    ``available_at`` order. In a project that names no lane, None is the
    default lane alone and sends what it always sent
    (``test_with_no_named_lanes_every_lane_sends_what_it_always_sent``).

    ``batch_size`` sizes each claim in place of ``BATCH_SIZE``, and
    ``lane_batch_sizes`` sizes the claims of the lanes it names in place of
    ``batch_size``; a size below one, or a lane in it this call does not
    serve, is refused.

    ``limit`` caps the call's total and is shared between the lanes with work,
    so a cron running ``--once --limit 100`` over a lane with a burst and a
    lane without one does not spend every run on the burst. Each lane's claim
    takes its share of what is left: what is left divided by the lanes still
    open in this rotation, itself included, rounded up
    (``test_a_limit_is_shared_between_the_lanes_with_work``). A lane that
    claims fewer than its share is drained, and is not claimed again in the
    call; what it did not take falls to the lanes after it, and the call
    rotates again while some of the limit is left and some lane is open
    (``test_a_drained_lanes_share_goes_to_the_lanes_with_work``). So a lane
    with work gets at least ``limit // n`` of a call serving ``n`` lanes, and
    with one lane this is one claim of ``limit`` rows. A limit below the
    number of lanes gives one row each to the first lanes in sorted order
    (``test_a_limit_below_the_number_of_lanes_serves_the_first_lanes``). Rows
    handed back on a deferral do not count against it, since they were not
    delivered
    (``test_rows_handed_back_on_a_deferral_do_not_count_against_the_limit``).

    The sizes cannot be combined with ``limit``, which sizes each claim as its
    lane's share of it: accepting both would silently ignore the sizes
    (``test_a_limit_and_a_batch_size_together_are_refused``,
    ``test_a_limit_with_lane_sizes_is_refused``).

    A receiver deferring with ``RetryAfter(counts=False)`` sets its lane aside
    for the rest of the call: the unstarted rest of the batch, every row of
    which is in that lane, is handed back rather than attempted, and the lane
    is not claimed again, while every other lane goes on being delivered
    (``test_a_deferral_sets_its_lane_aside_and_the_pass_delivers_the_rest``).
    Unlike the relay's pause, this one is held for the call alone and writes
    no ``LanePauseRecord``.

    A lane a relay or ``pause_lane`` paused, by a ``LanePauseRecord`` whose
    ``until`` is past the call's start (``now``, if given), is not claimed in
    the call; the pauses are read once, when it starts
    (``test_a_lane_a_relay_paused_is_not_claimed_while_the_others_are``,
    ``test_the_pauses_are_read_once_per_call``). So ``deliver_events --once``
    honours a pause as a running relay does, and ``drain_outbox(now=...)``
    past a pause's end delivers the lane
    (``test_a_pause_that_has_ended_at_the_calls_now_holds_nothing``).

    ``now`` is the moment every claim of the call is made at, in place of the
    clock: what is due, which backoff has run out and which lease has lapsed
    are all read against it. It is how ``drain_outbox(now=...)`` moves a test
    forward to a receiver's due time. Only the claims read it; the attempt
    itself runs and is recorded on the real clock, since a receiver's
    acknowledgement is a fact about when it ran. A claim told ``now`` spends
    no attempt on a lease it reads as lapsed and dead-letters nothing for one,
    since a ``now`` past the real clock reads a lease stamped a moment ago as
    lapsed; on the real clock a lapse spends an attempt as it does in the relay
    (``test_a_real_clock_pass_dead_letters_a_lapse_at_its_last_attempt``).
    """
    require_worker_id(worker_id)
    if limit is not None and batch_size is not None:
        raise ValueError(
            f"limit={limit} sizes each claim as its lane's share of it, so "
            f"batch_size={batch_size} would be ignored. Pass one or the other."
        )
    if limit is not None and lane_batch_sizes is not None:
        raise ValueError(
            f"limit={limit} sizes each claim as its lane's share of it, so "
            f"lane_batch_sizes would be ignored. Pass one or the other."
        )
    lanes = served_lanes(lane)
    size_of = lane_claim_sizes(lanes, batch_size=batch_size, lane_batch_sizes=lane_batch_sizes)

    counts: dict[DeliveryStatus, int] = {}
    start = in_project_time(now) if now is not None else timezone.now()
    closed = set(lane_pauses(registry.lanes() if lanes is None else lanes, start))
    deferred: list[str] = []
    remaining = limit
    set_aside: set[int] = set()
    while True:
        rotation = [
            name for name in (registry.lanes() if lanes is None else lanes) if name not in closed
        ]
        claimed = False
        for turn, this_lane in enumerate(rotation):
            if remaining is None:
                size = size_of(this_lane)
            elif remaining == 0:
                return counts
            else:
                size = math.ceil(remaining / (len(rotation) - turn))
            claimed_at = in_project_time(now) if now is not None else timezone.now()
            ids = claim_batch(
                worker_id=worker_id,
                now=claimed_at,
                lease=timedelta(
                    seconds=registry.claim_lease_seconds(
                        this_lane, default=setting("LEASE_SECONDS")
                    )
                ),
                limit=size,
                ignore_backoff=ignore_backoff,
                lane=this_lane,
                exclude_ids=set_aside,
                count_lapses=now is None,
            )
            claimed = claimed or bool(ids)
            unstarted = list(ids)
            while unstarted:
                delivery_id = unstarted.pop(0)
                outcome = dispatch_one(
                    delivery_id,
                    worker_id=worker_id,
                    on_deferral=lambda deferred_lane, _seconds: deferred.append(deferred_lane),
                )
                if now is not None:
                    if outcome is DeliveryStatus.PENDING:
                        set_aside.add(delivery_id)
                    elif outcome is None and _left_unfinished(delivery_id):
                        # Read back only if no outcome came back: a row run in place costs no query.
                        set_aside.add(delivery_id)
                if outcome is not None:
                    counts[outcome] = counts.get(outcome, 0) + 1
                if deferred:
                    closed.add(deferred.pop())
                    hand_back(unstarted, worker_id=worker_id, claimed_at=claimed_at)
                    break
            if remaining is not None:
                remaining -= len(ids) - len(unstarted)
                if len(ids) < size:
                    closed.add(this_lane)
        if not claimed:
            return counts


def _left_unfinished(delivery_id: int) -> bool:
    """Whether a row ``dispatch_one`` returned no outcome for is still waiting."""
    from django_domain_events.models.delivery_record import DeliveryRecord  # noqa: PLC0415 - needs the app registry

    return DeliveryRecord.objects.filter(
        pk=delivery_id, status__in=[DeliveryStatus.CLAIMED, DeliveryStatus.PENDING]
    ).exists()
