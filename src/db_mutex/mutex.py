"""Public ``Mutex`` API: sync and async acquire/release/heartbeat, context managers,
and the ``@mutex.singleton`` decorator.
"""

from __future__ import annotations

import contextlib
import dataclasses
import functools
import logging
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from typing import ParamSpec, TypeVar

from ._config import MutexConfig, default_instance_id
from .backends import BackendName, backend_from_dsn, resolve_async_core, resolve_sync_core
from .backends._core import AsyncConnectionPool, AsyncCoreBase, SyncConnectionPool, SyncCoreBase
from .metrics import MetricsHook

logger = logging.getLogger("db_mutex")

P = ParamSpec("P")
R = TypeVar("R")


class Mutex:
    """A distributed mutex backed by a single Postgres table.

    One ``Mutex`` maps to one ``lock_name``. Construct it once and reuse it — sync and
    async operations are both available on the same instance, though a given lock is
    typically driven from one side or the other in a given process.

    Supply exactly one connection source:

    - ``dsn`` (the common case): a libpq connection string passed straight to
      psycopg. Mutex opens and owns one dedicated connection per side (sync/async)
      used for it — fine for typical singleton-job / leader-election use, but it's an
      extra always-open connection per ``Mutex`` instance.
    - ``pool`` / ``async_pool``: an existing ``psycopg_pool.ConnectionPool`` /
      ``AsyncConnectionPool`` that your application already manages (e.g. behind
      pgbouncer). Mutex borrows a connection for the duration of each operation
      (acquire, heartbeat, release) and returns it — it never owns or closes the
      pool. Pass both if you use the mutex from both sync and async code.

    Example::

        mutex = Mutex(dsn="postgres://...", lock_name="nightly-report-job")
        with mutex.acquire(blocking=False) as acquired:
            if acquired:
                run_the_job()
            else:
                log.info("another instance is running the job")

    Or, reusing a pool your app already has::

        mutex = Mutex(lock_name="nightly-report-job", pool=app_pool)

    Args:
        dsn: libpq connection string / URL passed straight to psycopg. Omit if
            passing ``pool``/``async_pool`` instead.
        lock_name: name of the lock, unique per table. Max 64 characters.
        pool: a ``psycopg_pool.ConnectionPool`` to borrow sync connections from,
            instead of ``dsn``.
        async_pool: a ``psycopg_pool.AsyncConnectionPool`` to borrow async
            connections from, instead of ``dsn``.
        backend: ``"postgres"`` or ``"mysql"``. If omitted, inferred from the
            ``dsn`` scheme (``postgres://``/``postgresql://`` or ``mysql://``);
            defaults to ``"postgres"`` if that can't be inferred (e.g. a
            scheme-less ``pool``/``async_pool`` with no ``dsn``). MySQL support
            requires the ``db-mutex[mysql]`` extra and MySQL >= 8.0.16.
        instance_id: identifies this process as the holder. Defaults to
            ``<hostname>-<random>``; set explicitly if you want stable, recognizable
            IDs in logs and alerts (e.g. ``f"{hostname}-pid{os.getpid()}"``).
        table: name of the lock table. Defaults to ``mutex_lock``; override to run
            multiple independent lock tables in the same database.
        heartbeat_interval: seconds between heartbeats while the lock is held.
        alert_threshold: seconds of missed heartbeat before ``on_alert``/metrics fire,
            signalling on-call should investigate a possibly-stuck holder.
        stale_threshold: seconds of missed heartbeat before another instance is
            allowed to reclaim the lock outright, assuming the holder crashed.
        poll_interval: seconds between retries while blocking on ``acquire``.
        metrics: optional ``MetricsHook`` implementation (Prometheus, OTel, etc).
    """

    def __init__(
        self,
        dsn: str | None = None,
        lock_name: str = "",
        *,
        pool: SyncConnectionPool | None = None,
        async_pool: AsyncConnectionPool | None = None,
        backend: BackendName | None = None,
        instance_id: str | None = None,
        table: str = "mutex_lock",
        heartbeat_interval: float = 10.0,
        alert_threshold: float = 30.0,
        stale_threshold: float = 600.0,
        poll_interval: float = 0.5,
        metrics: MetricsHook | None = None,
    ) -> None:
        if dsn is None and pool is None and async_pool is None:
            raise ValueError("Mutex needs a connection source: pass dsn, pool, or async_pool")
        self.dsn = dsn
        self.pool = pool
        self.async_pool = async_pool
        resolved_backend = backend
        if resolved_backend is None and dsn is not None:
            resolved_backend = backend_from_dsn(dsn)
        self.backend: BackendName = resolved_backend or "postgres"
        self.config = MutexConfig(
            lock_name=lock_name,
            instance_id=instance_id or default_instance_id(),
            table=table,
            heartbeat_interval=heartbeat_interval,
            alert_threshold=alert_threshold,
            stale_threshold=stale_threshold,
            poll_interval=poll_interval,
        )
        self.metrics = metrics
        self._sync_core: SyncCoreBase | None = None
        self._async_core: AsyncCoreBase | None = None

    # -- properties -------------------------------------------------

    @property
    def lock_name(self) -> str:
        return self.config.lock_name

    @property
    def instance_id(self) -> str:
        return self.config.instance_id

    @property
    def held(self) -> bool:
        """Best-effort local flag: was the lock acquired and not yet released/lost?

        This reflects local state, not a fresh read of the database — a heartbeat
        failure updates it asynchronously (within one ``heartbeat_interval``), it
        does not poll on every access.
        """
        if self._sync_core is not None and self._sync_core._held:
            return True
        return bool(self._async_core is not None and self._async_core._held)

    # -- lazy core accessors -------------------------------------------------

    def _sync(self) -> SyncCoreBase:
        if self._sync_core is None:
            if self.dsn is None and self.pool is None:
                raise ValueError(
                    "this Mutex has no sync connection source configured "
                    "(pass dsn or pool) — only async_pool was given"
                )
            core_cls = resolve_sync_core(self.backend)
            self._sync_core = core_cls(self.config, self.metrics, dsn=self.dsn, pool=self.pool)
        return self._sync_core

    def _async(self) -> AsyncCoreBase:
        if self._async_core is None:
            if self.dsn is None and self.async_pool is None:
                raise ValueError(
                    "this Mutex has no async connection source configured "
                    "(pass dsn or async_pool) — only pool was given"
                )
            core_cls = resolve_async_core(self.backend)
            self._async_core = core_cls(
                self.config, self.metrics, dsn=self.dsn, pool=self.async_pool
            )
        return self._async_core

    # -- schema -------------------------------------------------

    def create_schema(self) -> None:
        """Create the lock table if it doesn't already exist. Safe to call repeatedly."""
        self._sync().ensure_schema()

    async def create_schema_async(self) -> None:
        """Async counterpart to ``create_schema``."""
        await self._async().ensure_schema()

    # -- sync API -------------------------------------------------

    @contextlib.contextmanager
    def acquire(self, blocking: bool = False, timeout: float | None = None) -> Iterator[bool]:
        """Context manager. Yields ``True`` if the lock was acquired, ``False`` otherwise.

        With ``blocking=False`` (default), returns immediately either way — check the
        yielded value to decide whether to proceed. With ``blocking=True``, waits
        (polling every ``poll_interval`` seconds) until the lock frees up or
        ``timeout`` elapses, raising ``LockAcquisitionTimeout`` on timeout.

        The lock is released automatically on exiting the ``with`` block, regardless
        of whether the body raises.
        """
        core = self._sync()
        acquired = core.acquire(blocking=blocking, timeout=timeout)
        try:
            yield acquired
        finally:
            if acquired:
                core.release()

    def release(self) -> None:
        """Release the lock outright (deletes the row) and stop the heartbeat thread.

        Prefer the ``acquire()`` context manager, which calls this for you. Raises
        ``LockNotHeldError`` if this instance no longer holds the lock (e.g. it was
        reclaimed after a missed heartbeat).
        """
        self._sync().release()

    def heartbeat(self) -> None:
        """Manually send one heartbeat. Not usually needed — ``acquire()`` starts a
        background thread that does this automatically. Raises ``LockNotHeldError``
        if the lock was reclaimed by another instance.
        """
        self._sync().heartbeat()

    def singleton(
        self,
        lock_name: str | None = None,
        *,
        blocking: bool = False,
        timeout: float | None = None,
    ) -> Callable[[Callable[P, R]], Callable[P, R | None]]:
        """Decorator: run the wrapped function only if the lock is acquired.

        Returns ``None`` (and logs at INFO level) instead of calling the function
        when another instance already holds the lock and ``blocking=False``::

            @mutex.singleton("nightly-report-job")
            def run_the_job():
                ...
        """
        target = self if lock_name is None else self._sibling(lock_name)

        def decorator(func: Callable[P, R]) -> Callable[P, R | None]:
            @functools.wraps(func)
            def wrapper(*args: P.args, **kwargs: P.kwargs) -> R | None:
                with target.acquire(blocking=blocking, timeout=timeout) as acquired:
                    if not acquired:
                        logger.info(
                            "db_mutex: skipping %s — lock %r held elsewhere",
                            func.__name__,
                            target.lock_name,
                        )
                        return None
                    return func(*args, **kwargs)

            return wrapper

        return decorator

    # -- async API -------------------------------------------------

    @contextlib.asynccontextmanager
    async def acquire_async(
        self, blocking: bool = True, timeout: float | None = None
    ) -> AsyncIterator[bool]:
        """Async counterpart to ``acquire()``. Note the different default: ``blocking``
        defaults to ``True`` here, matching the common async usage pattern of awaiting
        a turn rather than polling manually.
        """
        core = self._async()
        acquired = await core.acquire(blocking=blocking, timeout=timeout)
        try:
            yield acquired
        finally:
            if acquired:
                await core.release()

    async def release_async(self) -> None:
        await self._async().release()

    async def heartbeat_async(self) -> None:
        await self._async().heartbeat()

    def singleton_async(
        self,
        lock_name: str | None = None,
        *,
        blocking: bool = True,
        timeout: float | None = None,
    ) -> Callable[[Callable[P, Awaitable[R]]], Callable[P, Awaitable[R | None]]]:
        """Async counterpart to ``singleton()``."""
        target = self if lock_name is None else self._sibling(lock_name)

        def decorator(func: Callable[P, Awaitable[R]]) -> Callable[P, Awaitable[R | None]]:
            @functools.wraps(func)
            async def wrapper(*args: P.args, **kwargs: P.kwargs) -> R | None:
                async with target.acquire_async(blocking=blocking, timeout=timeout) as acquired:
                    if not acquired:
                        logger.info(
                            "db_mutex: skipping %s — lock %r held elsewhere",
                            func.__name__,
                            target.lock_name,
                        )
                        return None
                    return await func(*args, **kwargs)

            return wrapper

        return decorator

    # -- lifecycle -------------------------------------------------

    def close(self) -> None:
        """Close the underlying sync connection. Does not release the lock — call
        ``release()`` first if you want a clean shutdown.
        """
        if self._sync_core is not None:
            self._sync_core.close()

    async def close_async(self) -> None:
        if self._async_core is not None:
            await self._async_core.close()

    # -- internals -------------------------------------------------

    def _sibling(self, lock_name: str) -> Mutex:
        """A new Mutex for a different lock_name, same connection source/config/metrics."""
        overrides = dataclasses.replace(
            self.config, lock_name=lock_name, instance_id=self.config.instance_id
        )
        sibling = Mutex.__new__(Mutex)
        sibling.dsn = self.dsn
        sibling.pool = self.pool
        sibling.async_pool = self.async_pool
        sibling.backend = self.backend
        sibling.config = overrides
        sibling.metrics = self.metrics
        sibling._sync_core = None
        sibling._async_core = None
        return sibling
