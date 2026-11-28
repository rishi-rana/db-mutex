"""Mutex can be given either a dsn (it opens its own dedicated connection) or an
existing pool (it borrows a connection per operation and gives it back). This
verifies pool mode works end to end and that Mutex never closes a caller-owned pool.
"""

from __future__ import annotations

import asyncio

import pytest
from psycopg_pool import AsyncConnectionPool, ConnectionPool

from db_mutex import Mutex


def test_missing_connection_source_raises():
    with pytest.raises(ValueError, match="connection source"):
        Mutex(lock_name="no-source-lock")


def _skip_unless_postgres(backend: str) -> None:
    # psycopg_pool wraps psycopg, which is Postgres-only — these tests exercise
    # *pool* wiring specifically (never-close-a-caller's-pool, sync/async mismatch
    # errors), not backend SQL correctness, so running them once against the
    # reference backend is enough. Neither PyMySQL nor asyncmy ship an off-the-shelf
    # pool client to test the MySQL side of this with a real pool object, rather
    # than a fake stand-in that wouldn't actually prove anything.
    if backend != "postgres":
        pytest.skip("pool-wiring tests only run against the Postgres backend")


def test_sync_only_pool_raises_clear_error_on_async_use(dsn, backend):
    _skip_unless_postgres(backend)
    with ConnectionPool(dsn, min_size=1, max_size=2, open=True) as pool:
        mutex = Mutex(lock_name="pool-async-mismatch", pool=pool)
        with pytest.raises(ValueError, match="async connection source"):
            asyncio.run(mutex.heartbeat_async())


def test_acquire_release_via_sync_pool(dsn, backend):
    _skip_unless_postgres(backend)
    with ConnectionPool(dsn, min_size=1, max_size=4, open=True) as pool:
        mutex = Mutex(
            lock_name="pool-lock",
            pool=pool,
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
    _skip_unless_postgres(backend)
    with ConnectionPool(dsn, min_size=1, max_size=4, open=True) as pool:
        holder = Mutex(lock_name="shared-pool-lock", pool=pool)
        contender = Mutex(lock_name="shared-pool-lock", pool=pool)
        holder.create_schema()

        with holder.acquire(blocking=False) as acquired:
            assert acquired is True
            with contender.acquire(blocking=False) as got_it:
                assert got_it is False


async def test_acquire_release_via_async_pool(dsn, backend):
    _skip_unless_postgres(backend)
    async with AsyncConnectionPool(dsn, min_size=1, max_size=4, open=False) as pool:
        await pool.open()
        mutex = Mutex(lock_name="async-pool-lock", async_pool=pool)
        await mutex.create_schema_async()

        async with mutex.acquire_async(blocking=False) as acquired:
            assert acquired is True
        assert mutex.held is False

        async with pool.connection() as conn, conn.cursor() as cur:
            await cur.execute("SELECT 1")
            assert await cur.fetchone() == (1,)
