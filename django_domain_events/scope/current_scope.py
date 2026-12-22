from __future__ import annotations

from contextvars import ContextVar

from django_domain_events.types.scope import Scope

# Default None rather than a Scope instance. A default would be shared by every
# context that never sets one, and Scope carries a dict -- so anything handed
# that dict could edit what every later unattributed event records.
_scope: ContextVar[Scope | None] = ContextVar("django_domain_events_scope", default=None)


def current_scope() -> Scope:
    """The scope in effect right now. Read at fire time, never later.

    A fresh empty Scope when none is set, not a shared one: a singleton's dict
    would be handed to callers and to receivers, and one mutation would reach
    every later event in the process.
    """
    return _scope.get() or Scope()
