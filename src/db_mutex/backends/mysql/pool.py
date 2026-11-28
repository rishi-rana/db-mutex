"""Pool-mode support for the MySQL backend, so it offers the same ``pool=``/
``async_pool=`` capability the Postgres backend has via ``psycopg_pool``.

- **Sync**: PyMySQL has no built-in pool, but ``DBUtils``' ``PooledDB`` is the
  standard third-party one for it, and its ``connection()`` already returns an
  object implementing ``__enter__``/``__exit__`` — it satisfies
  ``backends._core.SyncConnectionPool`` as-is, no adapter needed.
  ``create_sync_pool`` below is just a convenience that parses the ``mysql://``
  dsn for you.
- **Async**: ``asyncmy`` does ship a pool (``asyncmy.create_pool``), but its API
  is ``acquire()``/``release()`` (aiomysql-style), not the
  ``.connection()`` async-context-manager shape ``backends._core.AsyncConnectionPool``
  expects. ``AsyncMySQLPool`` below adapts one to the other.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator
from typing import TYPE_CHECKING, Any

import pymysql
from dbutils.pooled_db import PooledDB

from ._dsn import parse_mysql_dsn

if TYPE_CHECKING:
    import asyncmy


def create_sync_pool(
    dsn: str, *, mincached: int = 1, maxconnections: int = 10, **kwargs: Any
) -> PooledDB:
    """A ``DBUtils`` ``PooledDB`` wired up for PyMySQL from a ``mysql://`` dsn.

    The returned object already satisfies ``SyncConnectionPool`` — pass it
    straight to ``Mutex(pool=..., backend="mysql")``.
    """
    return PooledDB(
        creator=pymysql,
        mincached=mincached,
        maxconnections=maxconnections,
        **parse_mysql_dsn(dsn),
        **kwargs,
    )


class AsyncMySQLPool:
    """Adapts an ``asyncmy.Pool`` to the ``.connection()`` async-context-manager
    shape ``AsyncConnectionPool`` expects, so it can be passed to
    ``Mutex(async_pool=..., backend="mysql")`` the same way a
    ``psycopg_pool.AsyncConnectionPool`` is for Postgres.
    """

    def __init__(self, pool: asyncmy.Pool) -> None:
        # asyncmy is only a hard import here, inside the async-pool code path — the
        # sync pool (create_sync_pool, above) must work without it installed.
        self._pool = pool

    @contextlib.asynccontextmanager
    async def connection(self, timeout: float | None = None) -> AsyncIterator[Any]:
        conn = await self._pool.acquire()
        try:
            yield conn
        finally:
            self._pool.release(conn)

    async def close(self) -> None:
        self._pool.close()
        await self._pool.wait_closed()


async def create_async_pool(
    dsn: str, *, minsize: int = 1, maxsize: int = 10, **kwargs: Any
) -> AsyncMySQLPool:
    """An ``AsyncMySQLPool`` wired up for asyncmy from a ``mysql://`` dsn."""
    import asyncmy  # deliberately lazy import; see AsyncMySQLPool.__init__

    pool = await asyncmy.create_pool(
        minsize=minsize, maxsize=maxsize, **parse_mysql_dsn(dsn), **kwargs
    )
    return AsyncMySQLPool(pool)
