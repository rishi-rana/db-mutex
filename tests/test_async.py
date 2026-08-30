from __future__ import annotations

import asyncio
import contextlib

import pytest

from postgres_mutex import LockAcquisitionTimeout, Mutex


def make_async_mutex(dsn: str, lock_name: str, **kwargs: object) -> Mutex:
    defaults: dict[str, object] = dict(
        heartbeat_interval=0.2,
        alert_threshold=0.6,
        stale_threshold=1.2,
        poll_interval=0.05,
    )
    defaults.update(kwargs)
    m = Mutex(dsn, lock_name, **defaults)  # type: ignore[arg-type]
    return m


@pytest.fixture
async def amutex_factory(dsn: str):
    created: list[Mutex] = []

    async def _factory(lock_name: str = "async-lock", **kwargs: object) -> Mutex:
        m = make_async_mutex(dsn, lock_name, **kwargs)
        await m.create_schema_async()
        created.append(m)
        return m

    yield _factory

    for m in created:
        with contextlib.suppress(Exception):
            await m.close_async()


async def test_async_acquire_release(amutex_factory):
    mutex = await amutex_factory()
    async with mutex.acquire_async(blocking=False) as acquired:
        assert acquired is True
    assert mutex.held is False


async def test_async_contention(amutex_factory):
    holder = await amutex_factory("async-shared")
    async with holder.acquire_async(blocking=False) as acquired:
        assert acquired is True
        contender = await amutex_factory("async-shared")
        async with contender.acquire_async(blocking=False) as got_it:
            assert got_it is False


async def test_async_blocking_timeout(amutex_factory):
    holder = await amutex_factory("async-blocking")
    async with holder.acquire_async(blocking=False) as acquired:
        assert acquired
        contender = await amutex_factory("async-blocking")
        with pytest.raises(LockAcquisitionTimeout):
            async with contender.acquire_async(blocking=True, timeout=0.3):
                pass


async def test_async_blocking_succeeds_after_release(amutex_factory):
    holder = await amutex_factory("async-relay")

    async def hold_then_release() -> bool:
        async with holder.acquire_async(blocking=False) as acquired:
            await asyncio.sleep(0.4)
            return acquired

    task = asyncio.create_task(hold_then_release())
    await asyncio.sleep(0.1)

    contender = await amutex_factory("async-relay")
    async with contender.acquire_async(blocking=True, timeout=5) as got_it:
        assert got_it is True

    assert await task is True


async def test_async_stale_lock_reclaimed(amutex_factory):
    crashed = await amutex_factory("async-crash")
    core = crashed._async()
    assert await core.try_acquire() is True
    await core.stop_heartbeat()

    await asyncio.sleep(1.5)

    contender = await amutex_factory("async-crash")
    assert await contender._async().try_acquire() is True


async def test_singleton_async_decorator_skips_when_held(amutex_factory):
    holder = await amutex_factory("async-singleton")
    calls: list[str] = []

    @holder.singleton_async(blocking=False)
    async def job() -> str:
        calls.append("ran")
        return "done"

    async with holder.acquire_async(blocking=False):
        result = await job()

    assert result is None
    assert calls == []
