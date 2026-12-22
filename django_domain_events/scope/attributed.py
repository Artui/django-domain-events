from __future__ import annotations

import json
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import replace
from typing import Any
from uuid import UUID, uuid4

from django.contrib.auth import get_user_model

from django_domain_events.scope.current_scope import _scope, current_scope
from django_domain_events.scope.inherited_correlation_id import inherited_correlation_id
from django_domain_events.types.actor import Actor
from django_domain_events.types.scope import Scope

__all__ = ["attributed", "current_scope"]


@contextmanager
def attributed(
    *,
    actor: Any = None,
    actor_key: str = "",
    actor_label: str = "",
    correlation_id: UUID | None = None,
    **data: Any,
) -> Generator[Scope]:
    """Attach ambient facts to every event fired inside this block.

    Nested blocks layer: an inner one overrides what it sets and inherits the
    rest, so a request-level actor survives a block that only adds a source. The
    actor is one such thing - naming any part of it replaces all of it, because
    a key from one block beside a user id from another describes two actors.

    ``actor`` is any object; its identity is derived once, here. Only an instance
    of the user model reaches the ``actor`` column, which is a foreign key to it;
    everything else is identified by ``actor_key`` alone.
    """
    incoming = Scope(
        actor=_actor_from(actor, actor_key, actor_label),
        correlation_id=correlation_id,
        data=_json_safe(data),
    )
    merged = current_scope().merged(incoming)
    if merged.correlation_id is None:
        merged = replace(merged, correlation_id=inherited_correlation_id() or uuid4())

    token = _scope.set(merged)
    try:
        yield merged
    finally:
        _scope.reset(token)


def _actor_from(actor: Any, actor_key: str, actor_label: str) -> Actor:
    """Derive the actor triple, once, at capture."""
    if getattr(actor, "is_anonymous", False):
        actor = None
    if actor is None and not actor_key and not actor_label:
        return Actor()
    if actor is None:
        return Actor(key=actor_key, label=actor_label or actor_key)
    return Actor(
        key=actor_key or _key_for(actor),
        label=actor_label or str(actor),
        user_pk=_user_pk(actor),
    )


def _key_for(actor: Any) -> str:
    meta = getattr(actor, "_meta", None)
    if meta is None:
        return str(actor)
    return f"{meta.app_label}.{meta.object_name}:{actor.pk}"


def _user_pk(actor: Any) -> Any:
    """The primary key only when the actor really is the user model."""
    user_model = get_user_model()
    if not isinstance(actor, user_model) or actor.pk is None:
        return None
    return actor.pk


def _json_safe(data: dict[str, Any]) -> dict[str, Any]:
    """Refuse un-encodable scope data here, where the caller can see why."""
    try:
        json.dumps(data)
    except TypeError as exc:
        raise TypeError(
            f"attributed() data must be JSON-serialisable, and this is not: {exc}"
        ) from exc
    return data
