"""Exceptions raised by postgres_mutex."""

from __future__ import annotations


class PgMutexError(Exception):
    """Base class for all postgres_mutex errors."""


class LockAcquisitionTimeout(PgMutexError):
    """Raised when a blocking ``acquire()`` times out before the lock frees up."""

    def __init__(self, lock_name: str, timeout: float) -> None:
        self.lock_name = lock_name
        self.timeout = timeout
        super().__init__(f"timed out after {timeout}s waiting to acquire lock {lock_name!r}")


class LockNotHeldError(PgMutexError):
    """Raised by ``release()`` or ``heartbeat()`` when the caller is not the current holder.

    This happens when the lock was stolen out from under an instance because its
    heartbeat went stale for longer than ``stale_threshold`` — i.e. another instance
    already decided this one had crashed.
    """

    def __init__(self, lock_name: str) -> None:
        self.lock_name = lock_name
        super().__init__(
            f"lock {lock_name!r} is not held by this instance "
            "(it may have been reclaimed after a missed heartbeat)"
        )
