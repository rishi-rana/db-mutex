"""Raw SQL for the mutex_lock table — MySQL dialect.

Mirrors ``backends/postgres/_sql.py`` with the dialect differences spelled out below
(see the project plan for the full rationale):

- No ``RETURNING`` on UPDATE/DELETE — callers check ``cursor.rowcount`` instead.
- ``TIMESTAMPDIFF(MICROSECOND, ...) / 1000000`` in place of ``EXTRACT(EPOCH FROM
  ...)`` — ``TIMESTAMPDIFF(SECOND, ...)`` truncates to whole seconds, which silently
  breaks any threshold finer than 1s (e.g. this project's own fast test fixtures).
- ``DATETIME(6)`` + explicit ``UTC_TIMESTAMP()`` in place of ``TIMESTAMPTZ`` +
  ``now()``, so a connection's session ``time_zone`` is never load-bearing.
- Backtick identifier quoting (handled by ``quote_identifier`` below, not psycopg's
  ``sql`` module).
- ``ENGINE=InnoDB`` pinned explicitly (needed for ``FOR UPDATE`` row locks and
  transactions; also the default engine, but don't rely on that staying true).
- ``CHECK (locked = 1)`` requires MySQL >= 8.0.16 to actually be enforced rather than
  silently ignored — this backend is MySQL 8.0.16+ only.
"""

from __future__ import annotations


def quote_identifier(name: str) -> str:
    """Backtick-quote an identifier, escaping any literal backtick in the name."""
    return "`" + name.replace("`", "``") + "`"


CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS {table} (
    lock_name      VARCHAR(64) NOT NULL,
    locked         INT NOT NULL DEFAULT 1,
    instance_id    VARCHAR(64) NOT NULL,
    last_heartbeat DATETIME(6) NOT NULL,
    acquired_at    DATETIME(6) NOT NULL,
    CONSTRAINT {table_uq} UNIQUE (locked, lock_name),
    CONSTRAINT {table_chk} CHECK (locked = 1)
) ENGINE=InnoDB
"""

# Same locate-then-act sequence as the Postgres backend (see its _sql.py for the full
# rationale on why this isn't a single INSERT ... ON DUPLICATE KEY statement): run
# inside one explicit transaction, SELECT ... FOR UPDATE to serialize concurrent
# acquirers for the same lock_name against an existing row, then branch on whether a
# row exists and how stale it is.
SELECT_FOR_ACQUIRE = """
SELECT instance_id,
       TIMESTAMPDIFF(MICROSECOND, last_heartbeat, UTC_TIMESTAMP(6)) / 1000000
           AS seconds_since_heartbeat
FROM {table}
WHERE lock_name = %(lock_name)s
FOR UPDATE
"""

DELETE_ROW = """
DELETE FROM {table}
WHERE lock_name = %(lock_name)s
"""

INSERT_ROW = """
INSERT INTO {table} (lock_name, locked, instance_id, last_heartbeat, acquired_at)
VALUES (%(lock_name)s, 1, %(instance_id)s, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))
"""

# No RETURNING in MySQL — the caller checks cursor.rowcount instead of fetching a row.
HEARTBEAT = """
UPDATE {table}
SET last_heartbeat = UTC_TIMESTAMP(6)
WHERE lock_name = %(lock_name)s AND instance_id = %(instance_id)s
"""

# Clean shutdown: delete the row outright so the next instance doesn't wait out the
# stale_threshold. Scoped to instance_id so a holder that already lost the lock to a
# stale-reclaim can't accidentally delete the new holder's row.
RELEASE = """
DELETE FROM {table}
WHERE lock_name = %(lock_name)s AND instance_id = %(instance_id)s
"""
