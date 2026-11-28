"""Backend-agnostic control flow shared by every backend's sync/async core.

The heartbeat thread/task, the blocking-poll loop, and alert logic are identical
regardless of which database is underneath — only the actual SQL/connection/
exception handling differs per backend. Putting that control flow here, once, means
a new backend can't silently drift from the proven Postgres behavior by getting the
locking logic slightly wrong in its own copy.

Each backend's sync module implements ``_SyncCoreBase``; each async module implements
``_AsyncCoreBase``. The abstract methods are exactly the parts that touch the
database: running the acquire sequence, sending a heartbeat, releasing, and ensuring
the schema exists.
"""

from __future__ import annotations

import abc
import asyncio
import contextlib
import dataclasses
import logging
import threading
import time
from typing import Any, Protocol

from .._config import MutexConfig
from ..exceptions import LockAcquisitionTimeout, LockNotHeldError
from ..metrics import MetricsHook, NullMetrics, safe_call

logger = logging.getLogger("db_mutex")


class SyncConnectionPool(Protocol):
    """Shape of a caller-supplied sync connection pool (e.g. ``psycopg_pool.ConnectionPool``):
    any object exposing a ``connection()`` context manager. Matched structurally so
    db_mutex doesn't need any particular pool package as a hard dependency.
    """

    def connection(self, timeout: float | None = None) -> Any: ...  # context manager


class AsyncConnectionPool(Protocol):
    """Async counterpart to ``SyncConnectionPool``."""

    def connection(self, timeout: float | None = None) -> Any: ...  # async context manager


@dataclasses.dataclass
class AcquireOutcome:
    """Result of one acquire attempt, as reported by a backend's ``_do_try_acquire``."""

    acquired: bool
    reclaimed_from: str | None = None
    holder: str | None = None
    seconds_since: float | None = None


class _AlertMixin:
    """Shared on-call-alert throttling, used by both the sync and async base."""

    config: MutexConfig
    metrics: MetricsHook
    _last_alert_at: float

    def _fire_alert(self, holder: str, seconds_since: float) -> None:
        now = time.monotonic()
        if now - self._last_alert_at < self.config.alert_threshold:
            return  # already alerted recently; don't page repeatedly every poll
        self._last_alert_at = now

        logger.warning(
            "db_mutex: lock %r held by %r with no heartbeat for %.1fs (alert threshold %.1fs)",
            self.config.lock_name,
            holder,
            seconds_since,
            self.config.alert_threshold,
        )
        safe_call(
            self.metrics,
            "alert",
            lock_name=self.config.lock_name,
            holder=holder,
            seconds_since_heartbeat=seconds_since,
        )


class SyncCoreBase(_AlertMixin, abc.ABC):
    """Shared sync control flow. Subclasses supply the DB-specific operations."""

    def __init__(
        self,
        config: MutexConfig,
        metrics: MetricsHook | None,
        *,
        dsn: str | None = None,
        pool: SyncConnectionPool | None = None,
    ) -> None:
        self.config = config
        self.metrics = metrics or NullMetrics()
        self.dsn = dsn
        self.pool = pool
        self._held = False
        self._lost = threading.Event()
        self._last_alert_at = 0.0
        self._heartbeat_thread: threading.Thread | None = None
        self._stop_heartbeat = threading.Event()

    # -- DB-specific hooks, implemented per backend -------------------------------

    @abc.abstractmethod
    def ensure_schema(self) -> None: ...

    @abc.abstractmethod
    def _do_try_acquire(self) -> AcquireOutcome: ...

    @abc.abstractmethod
    def _do_heartbeat(self) -> bool:
        """Send one heartbeat; return True if a row for this instance was matched."""

    @abc.abstractmethod
    def _do_release(self) -> bool:
        """Delete this instance's row; return True if a row was matched."""

    @abc.abstractmethod
    def close(self) -> None: ...

    # -- shared control flow -------------------------------------------------

    def try_acquire(self) -> bool:
        outcome = self._do_try_acquire()

        if not outcome.acquired:
            safe_call(
                self.metrics,
                "contended",
                lock_name=self.config.lock_name,
                instance_id=self.config.instance_id,
            )
            if (
                outcome.holder is not None
                and outcome.seconds_since is not None
                and outcome.seconds_since >= self.config.alert_threshold
            ):
                self._fire_alert(outcome.holder, outcome.seconds_since)
            return False

        self._held = True
        self._lost.clear()
        if outcome.reclaimed_from is not None:
            safe_call(
                self.metrics,
                "stale_reclaimed",
                lock_name=self.config.lock_name,
                instance_id=self.config.instance_id,
                previous_holder=outcome.reclaimed_from,
            )
            logger.warning(
                "db_mutex: reclaimed lock %r from stale holder %r (instance %r)",
                self.config.lock_name,
                outcome.reclaimed_from,
                self.config.instance_id,
            )
        safe_call(
            self.metrics,
            "acquired",
            lock_name=self.config.lock_name,
            instance_id=self.config.instance_id,
        )
        return True

    def heartbeat(self) -> None:
        start = time.monotonic()
        matched = self._do_heartbeat()
        elapsed = time.monotonic() - start

        if not matched:
            self._held = False
            self._lost.set()
            raise LockNotHeldError(self.config.lock_name)

        safe_call(
            self.metrics,
            "heartbeat_latency",
            lock_name=self.config.lock_name,
            instance_id=self.config.instance_id,
            seconds=elapsed,
        )

    def release(self) -> None:
        self.stop_heartbeat()
        matched = self._do_release()
        self._held = False
        if not matched:
            raise LockNotHeldError(self.config.lock_name)

        safe_call(
            self.metrics,
            "released",
            lock_name=self.config.lock_name,
            instance_id=self.config.instance_id,
        )

    # -- background heartbeat thread -------------------------------------------------

    def start_heartbeat(self) -> None:
        if self._heartbeat_thread is not None:
            return
        self._stop_heartbeat.clear()
        self._heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop,
            name=f"db-mutex-heartbeat-{self.config.lock_name}",
            daemon=True,
        )
        self._heartbeat_thread.start()

    def stop_heartbeat(self) -> None:
        self._stop_heartbeat.set()
        thread, self._heartbeat_thread = self._heartbeat_thread, None
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=self.config.heartbeat_interval)

    def _heartbeat_loop(self) -> None:
        while not self._stop_heartbeat.wait(self.config.heartbeat_interval):
            try:
                self.heartbeat()
            except LockNotHeldError:
                logger.error(
                    "db_mutex: lost lock %r (instance %r) — heartbeat missed the "
                    "stale window and another instance reclaimed it",
                    self.config.lock_name,
                    self.config.instance_id,
                )
                return
            except Exception:
                logger.exception(
                    "db_mutex: heartbeat failed for lock %r (instance %r); will retry",
                    self.config.lock_name,
                    self.config.instance_id,
                )

    # -- blocking wait -------------------------------------------------

    def acquire(self, blocking: bool, timeout: float | None) -> bool:
        if self.try_acquire():
            self.start_heartbeat()
            return True
        if not blocking:
            return False

        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            if deadline is not None and time.monotonic() >= deadline:
                raise LockAcquisitionTimeout(self.config.lock_name, timeout)  # type: ignore[arg-type]
            time.sleep(self.config.poll_interval)
            if self.try_acquire():
                self.start_heartbeat()
                return True


class AsyncCoreBase(_AlertMixin, abc.ABC):
    """Shared async control flow. Subclasses supply the DB-specific operations."""

    def __init__(
        self,
        config: MutexConfig,
        metrics: MetricsHook | None,
        *,
        dsn: str | None = None,
        pool: AsyncConnectionPool | None = None,
    ) -> None:
        self.config = config
        self.metrics = metrics or NullMetrics()
        self.dsn = dsn
        self.pool = pool
        self._held = False
        self._lost = asyncio.Event()
        self._last_alert_at = 0.0
        self._heartbeat_task: asyncio.Task[None] | None = None

    @abc.abstractmethod
    async def ensure_schema(self) -> None: ...

    @abc.abstractmethod
    async def _do_try_acquire(self) -> AcquireOutcome: ...

    @abc.abstractmethod
    async def _do_heartbeat(self) -> bool: ...

    @abc.abstractmethod
    async def _do_release(self) -> bool: ...

    @abc.abstractmethod
    async def close(self) -> None: ...

    async def try_acquire(self) -> bool:
        outcome = await self._do_try_acquire()

        if not outcome.acquired:
            safe_call(
                self.metrics,
                "contended",
                lock_name=self.config.lock_name,
                instance_id=self.config.instance_id,
            )
            if (
                outcome.holder is not None
                and outcome.seconds_since is not None
                and outcome.seconds_since >= self.config.alert_threshold
            ):
                self._fire_alert(outcome.holder, outcome.seconds_since)
            return False

        self._held = True
        self._lost = asyncio.Event()
        if outcome.reclaimed_from is not None:
            safe_call(
                self.metrics,
                "stale_reclaimed",
                lock_name=self.config.lock_name,
                instance_id=self.config.instance_id,
                previous_holder=outcome.reclaimed_from,
            )
            logger.warning(
                "db_mutex: reclaimed lock %r from stale holder %r (instance %r)",
                self.config.lock_name,
                outcome.reclaimed_from,
                self.config.instance_id,
            )
        safe_call(
            self.metrics,
            "acquired",
            lock_name=self.config.lock_name,
            instance_id=self.config.instance_id,
        )
        return True

    async def heartbeat(self) -> None:
        start = time.monotonic()
        matched = await self._do_heartbeat()
        elapsed = time.monotonic() - start

        if not matched:
            self._held = False
            self._lost.set()
            raise LockNotHeldError(self.config.lock_name)

        safe_call(
            self.metrics,
            "heartbeat_latency",
            lock_name=self.config.lock_name,
            instance_id=self.config.instance_id,
            seconds=elapsed,
        )

    async def release(self) -> None:
        await self.stop_heartbeat()
        matched = await self._do_release()
        self._held = False
        if not matched:
            raise LockNotHeldError(self.config.lock_name)

        safe_call(
            self.metrics,
            "released",
            lock_name=self.config.lock_name,
            instance_id=self.config.instance_id,
        )

    def start_heartbeat(self) -> None:
        if self._heartbeat_task is not None:
            return
        self._heartbeat_task = asyncio.ensure_future(self._heartbeat_loop())

    async def stop_heartbeat(self) -> None:
        task, self._heartbeat_task = self._heartbeat_task, None
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    async def _heartbeat_loop(self) -> None:
        try:
            while True:
                await asyncio.sleep(self.config.heartbeat_interval)
                try:
                    await self.heartbeat()
                except LockNotHeldError:
                    logger.error(
                        "db_mutex: lost lock %r (instance %r) — heartbeat missed the "
                        "stale window and another instance reclaimed it",
                        self.config.lock_name,
                        self.config.instance_id,
                    )
                    return
                except Exception:
                    logger.exception(
                        "db_mutex: heartbeat failed for lock %r (instance %r); will retry",
                        self.config.lock_name,
                        self.config.instance_id,
                    )
        except asyncio.CancelledError:
            raise

    async def acquire(self, blocking: bool, timeout: float | None) -> bool:
        if await self.try_acquire():
            self.start_heartbeat()
            return True
        if not blocking:
            return False

        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            if deadline is not None and time.monotonic() >= deadline:
                raise LockAcquisitionTimeout(self.config.lock_name, timeout)  # type: ignore[arg-type]
            await asyncio.sleep(self.config.poll_interval)
            if await self.try_acquire():
                self.start_heartbeat()
                return True
