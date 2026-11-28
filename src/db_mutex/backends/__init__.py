"""Backend resolution: maps a backend name to its sync/async core classes.

Imports are deferred into the resolver functions so that a user who only uses
Postgres never needs ``pymysql``/``asyncmy`` installed, and vice versa.
"""

from __future__ import annotations

from typing import Literal

from ._core import AsyncCoreBase, SyncCoreBase

BackendName = Literal["postgres", "mysql"]

_SCHEME_TO_BACKEND: dict[str, BackendName] = {
    "postgres": "postgres",
    "postgresql": "postgres",
    "mysql": "mysql",
}


def backend_from_dsn(dsn: str) -> BackendName | None:
    """Sniff a backend from a DSN's URL scheme, or None if it isn't recognized."""
    scheme = dsn.split("://", 1)[0] if "://" in dsn else None
    return None if scheme is None else _SCHEME_TO_BACKEND.get(scheme)


def resolve_sync_core(backend: BackendName) -> type[SyncCoreBase]:
    if backend == "postgres":
        from .postgres.sync import SyncMutexCore as PostgresSyncCore

        return PostgresSyncCore
    if backend == "mysql":
        from .mysql.sync import SyncMutexCore as MysqlSyncCore

        return MysqlSyncCore
    raise ValueError(f"unknown backend: {backend!r}")


def resolve_async_core(backend: BackendName) -> type[AsyncCoreBase]:
    if backend == "postgres":
        from .postgres.async_ import AsyncMutexCore as PostgresAsyncCore

        return PostgresAsyncCore
    if backend == "mysql":
        from .mysql.async_ import AsyncMutexCore as MysqlAsyncCore

        return MysqlAsyncCore
    raise ValueError(f"unknown backend: {backend!r}")
