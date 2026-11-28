"""Postgres async backend: mirrors sync.py but over psycopg's AsyncConnection."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator
from typing import Any

import psycopg
from psycopg import sql

from ..._config import MutexConfig
from ...metrics import MetricsHook
from .. import _core
from .._core import AsyncConnectionPool
from . import _sql


class AsyncMutexCore(_core.AsyncCoreBase):
    """Async counterpart to ``SyncMutexCore``.

    Either owns one dedicated connection (``dsn`` mode) or borrows short-lived
    connections from a caller-supplied pool (``pool`` mode) — see ``Mutex.__init__``.
    In ``dsn`` mode, a single asyncio task holds the connection and both issues
    heartbeats and serves ad hoc queries (acquire/release); the asyncio.Lock below
    just prevents two coroutines from interleaving queries on that one connection.
    In ``pool`` mode the lock is unnecessary (each borrow gets its own connection)
    but harmless, so the same code path is used for both.
    """

    def __init__(
        self,
        config: MutexConfig,
        metrics: MetricsHook | None,
        *,
        dsn: str | None = None,
        pool: AsyncConnectionPool | None = None,
    ) -> None:
        super().__init__(config, metrics, dsn=dsn, pool=pool)
        self._conn: psycopg.AsyncConnection[Any] | None = None
        self._db_lock = asyncio.Lock()

    async def _connection(self) -> psycopg.AsyncConnection[Any]:
        """The dedicated dsn-mode connection, opened lazily. Not used in pool mode."""
        if self._conn is None or self._conn.closed:
            assert self.dsn is not None
            self._conn = await psycopg.AsyncConnection.connect(self.dsn, autocommit=True)
        return self._conn

    @contextlib.asynccontextmanager
    async def _borrow(self) -> AsyncIterator[psycopg.AsyncConnection[Any]]:
        """Yield a connection to run one operation against.

        dsn mode: yields the long-lived dedicated connection, unchanged after use.
        pool mode: borrows one from the pool and returns it on exit — db_mutex never
        owns or closes a caller-supplied pool.
        """
        if self.pool is not None:
            async with self.pool.connection() as conn:
                yield conn
        else:
            yield await self._connection()

    async def ensure_schema(self) -> None:
        query = sql.SQL(_sql.CREATE_TABLE).format(
            table=sql.Identifier(self.config.table),
            table_uq=sql.Identifier(f"{self.config.table}_uq"),
            table_chk=sql.Identifier(f"{self.config.table}_chk_locked"),
        )
        async with self._db_lock, self._borrow() as conn, conn.cursor() as cur:
            await cur.execute(query)

    async def close(self) -> None:
        """Close the dedicated dsn-mode connection, if one was opened. In pool mode,
        this is a no-op — the pool belongs to the caller.
        """
        await self.stop_heartbeat()
        async with self._db_lock:
            if self._conn is not None and not self._conn.closed:
                await self._conn.close()

    async def _do_try_acquire(self) -> _core.AcquireOutcome:
        q_select = sql.SQL(_sql.SELECT_FOR_ACQUIRE).format(table=sql.Identifier(self.config.table))
        q_delete = sql.SQL(_sql.DELETE_ROW).format(table=sql.Identifier(self.config.table))
        q_insert = sql.SQL(_sql.INSERT_ROW).format(table=sql.Identifier(self.config.table))
        lock_params = {"lock_name": self.config.lock_name}
        insert_params = {"lock_name": self.config.lock_name, "instance_id": self.config.instance_id}

        async with self._db_lock, self._borrow() as conn:
            try:
                async with conn.transaction(), conn.cursor() as cur:
                    await cur.execute(q_select, lock_params)
                    row = await cur.fetchone()

                    if row is None:
                        await cur.execute(q_insert, insert_params)
                        return _core.AcquireOutcome(acquired=True)

                    holder, seconds_since = row
                    if seconds_since is not None and seconds_since >= self.config.stale_threshold:
                        await cur.execute(q_delete, lock_params)
                        await cur.execute(q_insert, insert_params)
                        return _core.AcquireOutcome(acquired=True, reclaimed_from=holder)

                    return _core.AcquireOutcome(
                        acquired=False, holder=holder, seconds_since=seconds_since
                    )
            except psycopg.errors.UniqueViolation:
                # See SyncMutexCore._do_try_acquire: SELECT ... FOR UPDATE can't
                # serialize two contenders racing to INSERT a lock row that doesn't
                # exist yet. The UNIQUE constraint still guarantees exactly one wins;
                # the loser just lost a race, not an error.
                return _core.AcquireOutcome(acquired=False)

    async def _do_heartbeat(self) -> bool:
        query = sql.SQL(_sql.HEARTBEAT).format(table=sql.Identifier(self.config.table))
        params = {"lock_name": self.config.lock_name, "instance_id": self.config.instance_id}
        async with self._db_lock, self._borrow() as conn, conn.cursor() as cur:
            await cur.execute(query, params)
            return await cur.fetchone() is not None

    async def _do_release(self) -> bool:
        query = sql.SQL(_sql.RELEASE).format(table=sql.Identifier(self.config.table))
        params = {"lock_name": self.config.lock_name, "instance_id": self.config.instance_id}
        async with self._db_lock, self._borrow() as conn, conn.cursor() as cur:
            await cur.execute(query, params)
            return await cur.fetchone() is not None
