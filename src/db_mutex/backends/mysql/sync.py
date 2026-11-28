"""MySQL sync backend: connection handling and acquire/release/heartbeat SQL over
PyMySQL. See ``backends/mysql/_sql.py`` for the dialect differences from Postgres.

Requires MySQL >= 8.0.16 (for enforced CHECK constraints) and the ``db-mutex[mysql]``
extra (``pymysql``).
"""

from __future__ import annotations

import contextlib
import threading
from collections.abc import Iterator

import pymysql
import pymysql.cursors
from pymysql.constants import CLIENT

from ..._config import MutexConfig
from ...metrics import MetricsHook
from .. import _core
from .._core import SyncConnectionPool
from . import _sql
from ._dsn import parse_mysql_dsn

_DUPLICATE_KEY_ERRNO = 1062


class SyncMutexCore(_core.SyncCoreBase):
    """MySQL counterpart to the Postgres ``SyncMutexCore`` — same dsn/pool modes and
    the same locking logic, delegated to the shared ``_core.SyncCoreBase``.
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
        self._conn: pymysql.connections.Connection | None = None
        self._db_lock = threading.Lock()

    def _connection(self) -> pymysql.connections.Connection:
        """The dedicated dsn-mode connection, opened lazily. Not used in pool mode."""
        if self._conn is None or not self._conn.open:
            assert self.dsn is not None
            self._conn = pymysql.connect(
                **parse_mysql_dsn(self.dsn),
                autocommit=True,
                cursorclass=pymysql.cursors.Cursor,
                # Without this, MySQL's UPDATE rowcount reflects rows *changed*, not
                # rows *matched* — a heartbeat that writes an identical microsecond
                # timestamp twice in a row would then read as "lock not held" even
                # though the row matched. FOUND_ROWS makes rowcount match psycopg's
                # RETURNING-based "was a row matched" semantics exactly.
                client_flag=CLIENT.FOUND_ROWS,
            )
            with self._conn.cursor() as cur:
                # Match Postgres's default READ COMMITTED (MySQL/InnoDB defaults to
                # REPEATABLE READ) so the acquire logic behaves identically across
                # backends rather than relying on isolation-level nuance to still
                # be correct.
                cur.execute("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED")
        return self._conn

    @contextlib.contextmanager
    def _borrow(self) -> Iterator[pymysql.connections.Connection]:
        if self.pool is not None:
            with self.pool.connection() as conn:
                yield conn
        else:
            yield self._connection()

    def ensure_schema(self) -> None:
        query = _sql.CREATE_TABLE.format(
            table=_sql.quote_identifier(self.config.table),
            table_uq=_sql.quote_identifier(f"{self.config.table}_uq"),
            table_chk=_sql.quote_identifier(f"{self.config.table}_chk_locked"),
        )
        with self._db_lock, self._borrow() as conn, conn.cursor() as cur:
            cur.execute(query)

    def close(self) -> None:
        self.stop_heartbeat()
        with self._db_lock:
            if self._conn is not None and self._conn.open:
                self._conn.close()

    def _do_try_acquire(self) -> _core.AcquireOutcome:
        table = _sql.quote_identifier(self.config.table)
        q_select = _sql.SELECT_FOR_ACQUIRE.format(table=table)
        q_delete = _sql.DELETE_ROW.format(table=table)
        q_insert = _sql.INSERT_ROW.format(table=table)
        lock_params = {"lock_name": self.config.lock_name}
        insert_params = {"lock_name": self.config.lock_name, "instance_id": self.config.instance_id}

        with self._db_lock, self._borrow() as conn:
            conn.begin()
            try:
                with conn.cursor() as cur:
                    cur.execute(q_select, lock_params)
                    row = cur.fetchone()

                    if row is None:
                        cur.execute(q_insert, insert_params)
                        outcome = _core.AcquireOutcome(acquired=True)
                    else:
                        holder, seconds_since = row
                        if (
                            seconds_since is not None
                            and seconds_since >= self.config.stale_threshold
                        ):
                            cur.execute(q_delete, lock_params)
                            cur.execute(q_insert, insert_params)
                            outcome = _core.AcquireOutcome(acquired=True, reclaimed_from=holder)
                        else:
                            outcome = _core.AcquireOutcome(
                                acquired=False, holder=holder, seconds_since=seconds_since
                            )
                conn.commit()
                return outcome
            except pymysql.err.IntegrityError as exc:
                conn.rollback()
                if exc.args and exc.args[0] == _DUPLICATE_KEY_ERRNO:
                    # Same race as the Postgres backend: SELECT ... FOR UPDATE can't
                    # serialize two contenders racing to INSERT a lock row that
                    # doesn't exist yet. The UNIQUE constraint still guarantees
                    # exactly one wins; the loser just lost a race, not an error.
                    return _core.AcquireOutcome(acquired=False)
                raise
            except Exception:
                conn.rollback()
                raise

    def _do_heartbeat(self) -> bool:
        query = _sql.HEARTBEAT.format(table=_sql.quote_identifier(self.config.table))
        params = {"lock_name": self.config.lock_name, "instance_id": self.config.instance_id}
        with self._db_lock, self._borrow() as conn, conn.cursor() as cur:
            cur.execute(query, params)
            return bool(cur.rowcount > 0)

    def _do_release(self) -> bool:
        query = _sql.RELEASE.format(table=_sql.quote_identifier(self.config.table))
        params = {"lock_name": self.config.lock_name, "instance_id": self.config.instance_id}
        with self._db_lock, self._borrow() as conn, conn.cursor() as cur:
            cur.execute(query, params)
            return bool(cur.rowcount > 0)
