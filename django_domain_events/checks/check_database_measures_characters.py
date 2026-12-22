from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from django.core.checks import Warning
from django.db import connections

from django_domain_events.delivery.write_alias import write_alias


def check_database_measures_characters(
    *, databases: Sequence[str] | None = None, **kwargs: Any
) -> list[Any]:
    """The write database counts a ``varchar``'s length in characters."""
    alias = write_alias()
    if not databases or alias not in databases:
        return []
    if connections[alias].vendor != "postgresql" or _server_encoding(alias) != "SQL_ASCII":
        return []
    return [
        Warning(
            f"The database behind {alias!r} is SQL_ASCII, which measures a varchar in "
            "bytes. This package's 255-character limits count characters, so a "
            "non-ASCII receiver key, event name, dedupe_key, suppression reason or "
            "actor label within them can still be refused by the insert with "
            "DataError.",
            hint=(
                "Move the event tables to a UTF8 database, or keep those strings "
                "ASCII. PostgreSQL itself advises against SQL_ASCII for non-ASCII data."
            ),
            id="django_domain_events.W009",
        )
    ]


def _server_encoding(alias: str) -> str:
    """The encoding Postgres stores this database's text in, as it spells it."""
    with connections[alias].cursor() as cursor:
        cursor.execute("SHOW server_encoding")
        (encoding,) = cursor.fetchone()
    return encoding
