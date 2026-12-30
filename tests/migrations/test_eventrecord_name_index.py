"""Tests mirroring ``migrations/0010_alter_eventrecord_name.py``."""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from django.db import connection
from django.db.migrations.executor import MigrationExecutor

from django_domain_events.models.event_record import EventRecord
from tests.conftest import Plans

APP = "django_domain_events"
BEFORE = [(APP, "0009_lanepauserecord")]


@pytest.fixture
def back_to_the_latest_schema(transactional_db: None) -> Iterator[None]:
    """Return to the newest migration, also from a rewind that failed part way."""
    try:
        yield
    finally:
        latest = MigrationExecutor(connection)
        latest.migrate(latest.loader.graph.leaf_nodes(APP))


def _indexes_leading_with_name() -> dict[str, list[str]]:
    with connection.cursor() as cursor:
        constraints = connection.introspection.get_constraints(cursor, EventRecord._meta.db_table)
    return {
        name: info["columns"]
        for name, info in constraints.items()
        if info["index"] and info["columns"][:1] == ["name"]
    }


@pytest.mark.django_db
def test_one_index_leads_with_the_event_name() -> None:
    """``db_index`` on the name costs a write per event, and two on Postgres, for no lookup."""
    assert list(_indexes_leading_with_name().values()) == [["name", "recorded_at"]]


def test_the_name_index_goes_and_comes_back(back_to_the_latest_schema: None) -> None:
    """Forwards drops only the single-column indexes, and backwards restores them."""
    latest = _indexes_leading_with_name()
    MigrationExecutor(connection).migrate(BEFORE)
    rewound = _indexes_leading_with_name()

    single = [columns for name, columns in rewound.items() if name not in latest]
    # Postgres has a second index, for LIKE.
    assert single == [["name"]] * (2 if connection.vendor == "postgresql" else 1)

    executor = MigrationExecutor(connection)
    executor.migrate(executor.loader.graph.leaf_nodes(APP))
    assert _indexes_leading_with_name() == latest


@pytest.mark.django_db
@pytest.mark.skipif(connection.vendor != "postgresql", reason="reads a Postgres plan")
def test_a_lookup_by_name_uses_the_index_on_name_and_time(plans_without_seqscan: Plans) -> None:
    (index,) = _indexes_leading_with_name()
    (plan,) = plans_without_seqscan(
        lambda: list(EventRecord.objects.filter(name="testapp.OrderPlaced"))
    )
    assert index in plan, plan
