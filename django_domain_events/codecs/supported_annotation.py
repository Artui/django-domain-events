from __future__ import annotations

import types
import typing
from datetime import date, datetime, time
from decimal import Decimal
from enum import Enum
from typing import Any
from uuid import UUID

from django_domain_events.utils import parse_datetime

# The set PayloadEncoder writes, so both halves of the round trip are defined by
# the same table.
_SCALARS: tuple[type, ...] = (str, int, float, bool, Decimal, UUID, datetime, date, time)


# Scalars that arrive as strings. str/int/float/bool survive JSON as themselves.
_PARSERS: dict[type, Any] = {
    Decimal: Decimal,
    UUID: UUID,
    datetime: parse_datetime,
    date: date.fromisoformat,
    time: time.fromisoformat,
}


def supported_annotation(annotation: Any) -> bool:
    """Whether ``DataclassCodec`` can rebuild a value of this annotation, pinned to it by a test."""
    origin = typing.get_origin(annotation)

    if origin is typing.Literal:
        return True

    if origin in (typing.Union, types.UnionType):
        args = [a for a in typing.get_args(annotation) if a is not type(None)]
        return len(args) == 1 and supported_annotation(args[0])

    if origin is list:
        return all(supported_annotation(arg) for arg in typing.get_args(annotation))

    if origin is tuple:
        args = typing.get_args(annotation)
        if len(args) == 2 and args[1] is Ellipsis:
            return supported_annotation(args[0])
        return bool(args) and all(supported_annotation(arg) for arg in args)

    if isinstance(annotation, type):
        return issubclass(annotation, Enum) or annotation in _PARSERS or annotation in _SCALARS

    return False
