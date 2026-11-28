"""Postgres sync backend: connection handling and acquire/release/heartbeat SQL over
psycopg 3. The reference backend — this behavior is what the crash-recovery,
contention, clock-skew, and network-partition tests were written against.
"""

from __future__ import annotations

import contextlib
import threading
from collections.abc import Iterator
from typing import Any

import psycopg
from psycopg import sql

from ..._config import MutexConfig
from ...metrics import MetricsHook
from .. import _core
from .._core import SyncConnectionPool
from . import _sql


class SyncMutexCore(_core.SyncCoreBase):
    """Does the actual SQL work, either over one dedicated connection (``dsn`` mode)
    or by borrowing short-lived connections from a caller-supplied pool (``pool``
    mode) — see ``Mutex.__init__``.

    A background thread sends heartbeats while the lock is held. In ``dsn`` mode, all
    queries against the single shared connection (from the main thread or the
    heartbeat thread) go through ``_db_lock`` — psycopg connections are not safe for
    concurrent use from multiple threads. In ``pool`` mode the lock is unnecessary
    (each borrow gets its own connection) but harmless, so the same code path is used
    for both to avoid maintaining two.
    """

    def __init__(
        self,
        config: MutexConfig,
        metrics: MetricsHook | None,
        *,
        dsn: str | None = None,
        pool: SyncConnectionPool | None = None,
    ) -> None:
        super().__init__(config, metrics, dsn=dsn, pool=pool)
        self._conn: psycopg.Connection[Any] | None = None
        self._db_lock = threading.Lock()

    # -- connection / schema -------------------------------------------------

    def _connection(self) -> psycopg.Connection[Any]:
        """The dedicated dsn-mode connection, opened lazily. Not used in pool mode."""
        if self._conn is None or self._conn.closed:
            assert self.dsn is not None
            self._conn = psycopg.connect(self.dsn, autocommit=True)
        return self._conn

    @contextlib.contextmanager
    def _borrow(self) -> Iterator[psycopg.Connection[Any]]:
        """Yield a connection to run one operation against.

        dsn mode: yields the long-lived dedicated connection, unchanged after use.
        pool mode: borrows one from the pool and returns it on exit — db_mutex never
        owns or closes a caller-supplied pool.
        """
        if self.pool is not None:
            with self.pool.connection() as conn:
                yield conn
        else:
            yield self._connection()

    def ensure_schema(self) -> None:
        query = sql.SQL(_sql.CREATE_TABLE).format(
            table=sql.Identifier(self.config.table),
            table_uq=sql.Identifier(f"{self.config.table}_uq"),
            table_chk=sql.Identifier(f"{self.config.table}_chk_locked"),
        )
        with self._db_lock, self._borrow() as conn, conn.cursor() as cur:
            cur.execute(query)

    def close(self) -> None:
        """Close the dedicated dsn-mode connection, if one was opened. In pool mode,
        this is a no-op — the pool belongs to the caller.
        """
        self.stop_heartbeat()
        with self._db_lock:
            if self._conn is not None and not self._conn.closed:
                self._conn.close()

    # -- core operations -------------------------------------------------

    def _do_try_acquire(self) -> _core.AcquireOutcome:
        q_select = sql.SQL(_sql.SELECT_FOR_ACQUIRE).format(table=sql.Identifier(self.config.table))
        q_delete = sql.SQL(_sql.DELETE_ROW).format(table=sql.Identifier(self.config.table))
        q_insert = sql.SQL(_sql.INSERT_ROW).format(table=sql.Identifier(self.config.table))
        lock_params = {"lock_name": self.config.lock_name}
        insert_params = {"lock_name": self.config.lock_name, "instance_id": self.config.instance_id}

        with self._db_lock, self._borrow() as conn:
            try:
                with conn.transaction(), conn.cursor() as cur:
                    cur.execute(q_select, lock_params)
                    row = cur.fetchone()

                    if row is None:
                        cur.execute(q_insert, insert_params)
                        return _core.AcquireOutcome(acquired=True)

                    holder, seconds_since = row
                    if seconds_since is not None and seconds_since >= self.config.stale_threshold:
                        cur.execute(q_delete, lock_params)
                        cur.execute(q_insert, insert_params)
                        return _core.AcquireOutcome(acquired=True, reclaimed_from=holder)

                    return _core.AcquireOutcome(
                        acquired=False, holder=holder, seconds_since=seconds_since
                    )
            except psycopg.errors.UniqueViolation:
                # SELECT ... FOR UPDATE only serializes against a row that already
                # exists — when the lock is free, two contenders can both see "no
                # row" and both attempt INSERT. The UNIQUE constraint is still the
                # source of truth: exactly one wins, and the loser just lost a race,
                # not an error. Treat it the same as ordinary contention.
                return _core.AcquireOutcome(acquired=False)

    def _do_heartbeat(self) -> bool:
        query = sql.SQL(_sql.HEARTBEAT).format(table=sql.Identifier(self.config.table))
        params = {"lock_name": self.config.lock_name, "instance_id": self.config.instance_id}
        with self._db_lock, self._borrow() as conn, conn.cursor() as cur:
            cur.execute(query, params)
            return cur.fetchone() is not None

    def _do_release(self) -> bool:
        query = sql.SQL(_sql.RELEASE).format(table=sql.Identifier(self.config.table))
        params = {"lock_name": self.config.lock_name, "instance_id": self.config.instance_id}
        with self._db_lock, self._borrow() as conn, conn.cursor() as cur:
            cur.execute(query, params)
            return cur.fetchone() is not None
