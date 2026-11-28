"""Parse a ``mysql://user:pass@host:port/dbname`` DSN into PyMySQL/asyncmy connect
kwargs. Postgres's ``dsn`` is handed straight to psycopg (which accepts libpq URLs
natively); MySQL drivers don't take a URL, so db_mutex parses it here instead
of pushing that parsing onto every caller.
"""

from __future__ import annotations

from typing import Any
from urllib.parse import unquote, urlparse


def parse_mysql_dsn(dsn: str) -> dict[str, Any]:
    parsed = urlparse(dsn)
    if parsed.scheme not in ("mysql", "mysql+pymysql"):
        raise ValueError(f"not a mysql:// DSN: {dsn!r}")

    kwargs: dict[str, Any] = {
        "host": parsed.hostname or "127.0.0.1",
        "port": parsed.port or 3306,
    }
    if parsed.username:
        kwargs["user"] = unquote(parsed.username)
    if parsed.password:
        kwargs["password"] = unquote(parsed.password)
    database = parsed.path.lstrip("/")
    if database:
        kwargs["database"] = database
    return kwargs
