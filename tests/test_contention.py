"""Many instances competing for the same lock: exactly one should win at a time,
and no two should ever believe they hold it simultaneously.
"""

from __future__ import annotations

import threading
import time


def test_only_one_of_many_concurrent_acquirers_wins(mutex_factory):
    n = 20
    results: list[bool] = [False] * n
    barrier = threading.Barrier(n)

    def attempt(i: int) -> None:
        mutex = mutex_factory("contended-lock")
        barrier.wait()  # maximize actual overlap of the acquire attempts
        with mutex.acquire(blocking=False) as acquired:
            results[i] = acquired
            if acquired:
                time.sleep(0.1)

    threads = [threading.Thread(target=attempt, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert sum(results) == 1


def test_sequential_contenders_all_eventually_get_a_turn(mutex_factory):
    winners: list[str] = []

    def worker(i: int) -> None:
        mutex = mutex_factory("relay-lock")
        with mutex.acquire(blocking=True, timeout=10) as acquired:
            assert acquired
            winners.append(mutex.instance_id)
            time.sleep(0.05)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(winners) == 8
    assert len(set(winners)) == 8  # each thread used a distinct instance_id


def test_no_two_holders_observe_the_lock_simultaneously(mutex_factory):
    """Overlap check: track wall-clock windows each winner believed it held the lock
    and assert no two windows intersect.
    """
    windows: list[tuple[float, float]] = []
    lock = threading.Lock()

    def worker() -> None:
        mutex = mutex_factory("overlap-lock")
        with mutex.acquire(blocking=True, timeout=10) as acquired:
            assert acquired
            start = time.monotonic()
            time.sleep(0.05)
            end = time.monotonic()
            with lock:
                windows.append((start, end))

    threads = [threading.Thread(target=worker) for _ in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    windows.sort()
    for (s1, e1), (s2, e2) in zip(windows, windows[1:], strict=False):
        assert e1 <= s2, f"overlapping hold windows: ({s1},{e1}) and ({s2},{e2})"
