from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class Actor:
    """Who acted, as one fact rather than three columns that can disagree."""

    key: str = ""
    label: str = ""
    user_pk: Any = None
    """Only ever a primary key of the swapped-in user model, because that is what
    the column is a foreign key to."""

    def __post_init__(self) -> None:
        if not self.key and not self.label:
            return
        from django_domain_events.models.event_record import EventRecord  # noqa: PLC0415 - needs the app registry

        limit = EventRecord.actor_key.field.max_length
        assert limit is not None
        if len(self.key) > limit:
            raise ValueError(
                f"Actor was given an actor_key of {len(self.key)} characters; the limit is "
                f"{limit}, the width of the indexed column the event row stores it in. "
                f"Clipping it would merge two actors sharing a prefix into one, and a longer "
                f"one is rejected by the database on Postgres and stored whole on SQLite. "
                f"Shorten the actor_key."
            )
        label_limit = EventRecord.actor_label.field.max_length
        object.__setattr__(self, "label", self.label[:label_limit])

    def __bool__(self) -> bool:
        return bool(self.key or self.label or self.user_pk is not None)
