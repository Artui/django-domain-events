from __future__ import annotations

import asyncio
import inspect
from collections.abc import Callable
from typing import Any

from asgiref.sync import async_to_sync

from django_domain_events.utils import (
    is_async_callable,
)


def run_to_completion(func: Callable[..., Any], *args: object) -> None:
    """Call a sync or an ``async def`` callable and return once it has finished."""
    if is_async_callable(func):
        try:
            async_to_sync(func)(*args)
        except asyncio.CancelledError as exc:
            raise RuntimeError(
                f"{_name(func)} was cancelled before it finished, so it is recorded as a failure."
            ) from exc
        return
    result = func(*args)
    if inspect.isawaitable(result) or inspect.isasyncgen(result):
        if inspect.iscoroutine(result):
            result.close()
        raise TypeError(
            f"{_name(func)} returned {type(result).__name__} instead of finishing its work, "
            f"so the work was not run. Declare it `async def` with no `yield` in its body, or, "
            f"if it is a sync wrapper around a coroutine function, mark it with "
            f"asgiref.sync.markcoroutinefunction."
        )


def _name(func: Callable[..., Any]) -> str:
    """The callable's qualified name for a message, or its repr where it has none."""
    return getattr(func, "__qualname__", None) or repr(func)
