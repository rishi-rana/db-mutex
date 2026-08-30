"""Raw SQL for the mutex_lock table.

Kept in one place so the acquire/steal logic — the one part of this project that has
to be exactly right — is easy to audit independently of the Python control flow
around it.
"""

from __future__ import annotations

CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS {table} (
    lock_name      VARCHAR(64) NOT NULL,
    locked         INT NOT NULL DEFAULT 1,
    instance_id    VARCHAR(64) NOT NULL,
    last_heartbeat TIMESTAMPTZ NOT NULL,
    acquired_at    TIMESTAMPTZ NOT NULL,
    CONSTRAINT {table_uq} UNIQUE (locked, lock_name),
    CONSTRAINT {table_chk} CHECK (locked = 1)
)
"""

# Acquire is a locate-then-act sequence run inside one explicit transaction (see
# SyncMutexCore.try_acquire / AsyncMutexCore.try_acquire):
#
#   1. SELECT_FOR_ACQUIRE ... FOR UPDATE locks the row (if any) so two concurrent
#      acquirers for the same lock_name serialize on it instead of racing.
#   2. If no row: INSERT_ROW.
#   3. If the row is stale (past stale_threshold): DELETE_ROW then INSERT_ROW.
#   4. Otherwise: no writes; the transaction commits as a no-op.
#
# Earlier this was a single statement with a data-modifying DELETE ... CTE feeding an
# INSERT ... ON CONFLICT. That looked atomic but isn't: sibling CTEs in one statement
# all execute against the *same* snapshot, so the INSERT's conflict check can't see
# rows the CTE's DELETE just removed — the delete would apply but the insert would
# still no-op, silently emptying the table. An explicit transaction with row-level
# locking avoids that pitfall and, as a bonus, lets us read the previous holder's
# instance_id directly instead of smuggling it out of a CTE.
SELECT_FOR_ACQUIRE = """
SELECT instance_id, EXTRACT(EPOCH FROM (now() - last_heartbeat)) AS seconds_since_heartbeat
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
VALUES (%(lock_name)s, 1, %(instance_id)s, now(), now())
"""

HEARTBEAT = """
UPDATE {table}
SET last_heartbeat = now()
WHERE lock_name = %(lock_name)s AND instance_id = %(instance_id)s
RETURNING 1
"""

# Clean shutdown: delete the row outright so the next instance doesn't wait out the
# stale_threshold. Scoped to instance_id so a holder that already lost the lock to a
# stale-reclaim can't accidentally delete the new holder's row.
RELEASE = """
DELETE FROM {table}
WHERE lock_name = %(lock_name)s AND instance_id = %(instance_id)s
RETURNING 1
"""
