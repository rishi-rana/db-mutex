"""Mutex can be given either a dsn (it opens its own dedicated connection) or an
existing pool (it borrows a connection per operation and gives it back). This
verifies pool mode works end to end and that Mutex never closes a caller-owned pool.

Runs against both backends — pool mode is a required capability for every backend
db_mutex supports, not a Postgres-only extra, so there's no backend-specific skip
here the way there used to be.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Iterator
from typing import Any

import pytest
from psycopg_pool import AsyncConnectionPool, ConnectionPool

from db_mutex import Mutex
from db_mutex.backends.mysql import pool as mysql_pool


def test_missing_connection_source_raises():
    with pytest.raises(ValueError, match="connection source"):
        Mutex(lock_name="no-source-lock")


@contextlib.contextmanager
def _sync_pool(backend: str, dsn: str) -> Iterator[Any]:
    if backend == "postgres":
        with ConnectionPool(dsn, min_size=1, max_size=4, open=True) as pool:
            yield pool
    else:
        pool = mysql_pool.create_sync_pool(dsn, mincached=1, maxconnections=4)
        try:
            yield pool
        finally:
            pool.close()


@contextlib.asynccontextmanager
async def _async_pool(backend: str, dsn: str) -> AsyncIterator[Any]:
    if backend == "postgres":
        async with AsyncConnectionPool(dsn, min_size=1, max_size=4, open=False) as pool:
            await pool.open()
            yield pool
    else:
        pool = await mysql_pool.create_async_pool(dsn, minsize=1, maxsize=4)
        try:
            yield pool
        finally:
            await pool.close()


def test_sync_only_pool_raises_clear_error_on_async_use(dsn, backend):
    with _sync_pool(backend, dsn) as pool:
        mutex = Mutex(lock_name="pool-async-mismatch", pool=pool, backend=backend)
        with pytest.raises(ValueError, match="async connection source"):
            asyncio.run(mutex.heartbeat_async())


def test_acquire_release_via_sync_pool(dsn, backend):
    with _sync_pool(backend, dsn) as pool:
        mutex = Mutex(
            lock_name="pool-lock",
            pool=pool,
            backend=backend,
            heartbeat_interval=0.2,
            alert_threshold=0.6,
            stale_threshold=1.2,
        )
        mutex.create_schema()

        with mutex.acquire(blocking=False) as acquired:
            assert acquired is True
        assert mutex.held is False

        # pool is still open and usable after Mutex is done with it — db_mutex never
        # closes a pool it doesn't own.
        with pool.connection() as conn, conn.cursor() as cur:
            cur.execute("SELECT 1")
            assert cur.fetchone() == (1,)


def test_two_mutexes_share_one_pool(dsn, backend):
    with _sync_pool(backend, dsn) as pool:
        holder = Mutex(lock_name="shared-pool-lock", pool=pool, backend=backend)
        contender = Mutex(lock_name="shared-pool-lock", pool=pool, backend=backend)
        holder.create_schema()

        with holder.acquire(blocking=False) as acquired:
            assert acquired is True
            with contender.acquire(blocking=False) as got_it:
                assert got_it is False


async def test_acquire_release_via_async_pool(dsn, backend):
    async with _async_pool(backend, dsn) as pool:
        mutex = Mutex(lock_name="async-pool-lock", async_pool=pool, backend=backend)
        await mutex.create_schema_async()

        async with mutex.acquire_async(blocking=False) as acquired:
            assert acquired is True
        assert mutex.held is False

        async with pool.connection() as conn, conn.cursor() as cur:
            await cur.execute("SELECT 1")
            assert await cur.fetchone() == (1,)
