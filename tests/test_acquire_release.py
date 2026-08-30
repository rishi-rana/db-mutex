from __future__ import annotations

import pytest

from postgres_mutex import LockAcquisitionTimeout, LockNotHeldError


def test_acquire_when_free(mutex_factory):
    mutex = mutex_factory()
    with mutex.acquire(blocking=False) as acquired:
        assert acquired is True
        assert mutex.held is True
    assert mutex.held is False


def test_acquire_when_held_nonblocking_returns_false(mutex_factory):
    holder = mutex_factory("shared-lock")
    with holder.acquire(blocking=False) as acquired:
        assert acquired is True

        contender = mutex_factory("shared-lock")
        with contender.acquire(blocking=False) as got_it:
            assert got_it is False


def test_release_frees_lock_for_next_acquirer(mutex_factory):
    first = mutex_factory("reusable-lock")
    with first.acquire(blocking=False) as acquired:
        assert acquired

    second = mutex_factory("reusable-lock")
    with second.acquire(blocking=False) as acquired:
        assert acquired is True


def test_context_manager_releases_on_exception(mutex_factory):
    mutex = mutex_factory("exc-lock")
    with pytest.raises(ValueError), mutex.acquire(blocking=False) as acquired:
        assert acquired
        raise ValueError("boom")

    other = mutex_factory("exc-lock")
    with other.acquire(blocking=False) as acquired:
        assert acquired is True


def test_manual_release_raises_if_not_held(mutex_factory):
    mutex = mutex_factory("manual-lock")
    with pytest.raises(LockNotHeldError):
        mutex.release()


def test_blocking_acquire_times_out(mutex_factory):
    holder = mutex_factory("blocking-lock")
    with holder.acquire(blocking=False) as acquired:
        assert acquired
        contender = mutex_factory("blocking-lock")
        with pytest.raises(LockAcquisitionTimeout), contender.acquire(blocking=True, timeout=0.3):
            pass


def test_blocking_acquire_succeeds_once_released(mutex_factory):
    import threading
    import time

    holder = mutex_factory("blocking-release-lock")
    results: dict[str, bool] = {}

    def hold_then_release() -> None:
        with holder.acquire(blocking=False) as acquired:
            results["acquired"] = acquired
            time.sleep(0.4)
        # lock released here, on context manager exit

    t = threading.Thread(target=hold_then_release)
    t.start()
    time.sleep(0.1)  # give the holder thread time to acquire first

    contender = mutex_factory("blocking-release-lock")
    with contender.acquire(blocking=True, timeout=5) as got_it:
        assert got_it is True

    t.join()
    assert results["acquired"] is True
