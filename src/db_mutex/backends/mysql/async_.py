"""MySQL async backend: mirrors sync.py but over asyncmy.

NOTE: asyncmy's API tracks PyMySQL's closely (connect kwargs, cursor.execute param
style, begin/commit/rollback, the ``CLIENT.FOUND_ROWS`` flag, and an
``IntegrityError`` with the MySQL errno in ``args[0]``) but wasn't exercised against
a running MySQL instance while writing this — verify against asyncmy's actual API
before relying on it, same as any new third-party integration.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator
from typing import Any

import asyncmy
import asyncmy.errors
from asyncmy.constants import CLIENT

from ..._config import MutexConfig
from ...metrics import MetricsHook
from .. import _core
from .._core import AsyncConnectionPool
from . import _sql
from ._dsn import parse_mysql_dsn

_DUPLICATE_KEY_ERRNO = 1062


class AsyncMutexCore(_core.AsyncCoreBase):
    """Async counterpart to the MySQL ``SyncMutexCore`` — same dsn/pool modes and the
    same locking logic, delegated to the shared ``_core.AsyncCoreBase``.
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
        self._conn: Any | None = None
        self._db_lock = asyncio.Lock()

    async def _connection(self) -> Any:
        """The dedicated dsn-mode connection, opened lazily. Not used in pool mode."""
        if self._conn is None or not self._conn.connected:
            assert self.dsn is not None
            self._conn = await asyncmy.connect(
                **parse_mysql_dsn(self.dsn),
                autocommit=True,
                client_flag=CLIENT.FOUND_ROWS,
            )
            async with self._conn.cursor() as cur:
                await cur.execute("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED")
        return self._conn

    @contextlib.asynccontextmanager
    async def _borrow(self) -> AsyncIterator[Any]:
        if self.pool is not None:
            async with self.pool.connection() as conn:
                yield conn
        else:
            yield await self._connection()

    async def ensure_schema(self) -> None:
        query = _sql.CREATE_TABLE.format(
            table=_sql.quote_identifier(self.config.table),
            table_uq=_sql.quote_identifier(f"{self.config.table}_uq"),
            table_chk=_sql.quote_identifier(f"{self.config.table}_chk_locked"),
        )
        async with self._db_lock, self._borrow() as conn, conn.cursor() as cur:
            await cur.execute(query)

    async def close(self) -> None:
        await self.stop_heartbeat()
        async with self._db_lock:
            if self._conn is not None and self._conn.connected:
                self._conn.close()

    async def _do_try_acquire(self) -> _core.AcquireOutcome:
        table = _sql.quote_identifier(self.config.table)
        q_select = _sql.SELECT_FOR_ACQUIRE.format(table=table)
        q_delete = _sql.DELETE_ROW.format(table=table)
        q_insert = _sql.INSERT_ROW.format(table=table)
        lock_params = {"lock_name": self.config.lock_name}
        insert_params = {"lock_name": self.config.lock_name, "instance_id": self.config.instance_id}

        async with self._db_lock, self._borrow() as conn:
            await conn.begin()
            try:
                async with conn.cursor() as cur:
                    await cur.execute(q_select, lock_params)
                    row = await cur.fetchone()

                    if row is None:
                        await cur.execute(q_insert, insert_params)
                        outcome = _core.AcquireOutcome(acquired=True)
                    else:
                        holder, seconds_since = row
                        if (
                            seconds_since is not None
                            and seconds_since >= self.config.stale_threshold
                        ):
                            await cur.execute(q_delete, lock_params)
                            await cur.execute(q_insert, insert_params)
                            outcome = _core.AcquireOutcome(acquired=True, reclaimed_from=holder)
                        else:
                            outcome = _core.AcquireOutcome(
                                acquired=False, holder=holder, seconds_since=seconds_since
                            )
                await conn.commit()
                return outcome
            except asyncmy.errors.IntegrityError as exc:
                await conn.rollback()
                if exc.args and exc.args[0] == _DUPLICATE_KEY_ERRNO:
                    # Same race as the sync/Postgres backends: SELECT ... FOR UPDATE
                    # can't serialize two contenders racing to INSERT a lock row that
                    # doesn't exist yet. The UNIQUE constraint still guarantees
                    # exactly one wins; the loser just lost a race, not an error.
                    return _core.AcquireOutcome(acquired=False)
                raise
            except Exception:
                await conn.rollback()
                raise

    async def _do_heartbeat(self) -> bool:
        query = _sql.HEARTBEAT.format(table=_sql.quote_identifier(self.config.table))
        params = {"lock_name": self.config.lock_name, "instance_id": self.config.instance_id}
        async with self._db_lock, self._borrow() as conn, conn.cursor() as cur:
            await cur.execute(query, params)
            return bool(cur.rowcount > 0)

    async def _do_release(self) -> bool:
        query = _sql.RELEASE.format(table=_sql.quote_identifier(self.config.table))
        params = {"lock_name": self.config.lock_name, "instance_id": self.config.instance_id}
        async with self._db_lock, self._borrow() as conn, conn.cursor() as cur:
            await cur.execute(query, params)
            return bool(cur.rowcount > 0)
