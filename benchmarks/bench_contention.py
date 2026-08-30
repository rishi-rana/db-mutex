"""Throughput under contention.

N workers (threads, each with its own Mutex/connection — standing in for N
separate service instances) continuously compete for the *same* lock for a fixed
wall-clock duration. Each successful acquisition holds the lock for a short
simulated critical section, then releases. We report total hand-offs and
hand-offs/sec across worker counts.

Hand-off latency after a release is bounded below by poll_interval (a losing
contender is asleep until its next poll), so this is run twice: once at the
library's default poll_interval (0.5s) to show that real, out-of-the-box
constraint, and once tuned down, to show what the same lock can do when a
workload actually needs faster hand-off.

Usage: BENCH_DSN=postgres://... python benchmarks/bench_contention.py
"""

from __future__ import annotations

import os
import threading
import time

from postgres_mutex import LockAcquisitionTimeout, Mutex

DURATION_SECONDS = 5.0
HOLD_SECONDS = 0.005  # simulated critical section
WORKER_COUNTS = [1, 2, 4, 8, 16, 32]


def worker(
    dsn: str, lock_name: str, poll_interval: float, stop_at: float, results: list, idx: int
) -> None:
    mutex = Mutex(
        dsn=dsn,
        lock_name=lock_name,
        heartbeat_interval=30,
        alert_threshold=60,
        stale_threshold=120,
        poll_interval=poll_interval,
    )
    count = 0
    while True:
        remaining = stop_at - time.perf_counter()
        if remaining <= 0:
            break
        try:
            with mutex.acquire(blocking=True, timeout=remaining) as acquired:
                if not acquired:
                    break
                time.sleep(HOLD_SECONDS)
                count += 1
        except LockAcquisitionTimeout:
            break  # deadline hit while waiting — not a real failure, just time's up
    results[idx] = count
    mutex.close()


def run_one(dsn: str, n_workers: int, poll_interval: float) -> tuple[int, float]:
    lock_name = f"bench-contention-{n_workers}-{poll_interval}"
    setup = Mutex(dsn=dsn, lock_name=lock_name)
    setup.create_schema()
    setup.close()

    results = [0] * n_workers
    start = time.perf_counter()
    stop_at = start + DURATION_SECONDS
    threads = [
        threading.Thread(target=worker, args=(dsn, lock_name, poll_interval, stop_at, results, i))
        for i in range(n_workers)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = time.perf_counter() - start

    return sum(results), elapsed


def main() -> None:
    dsn = os.environ["BENCH_DSN"]

    for poll_interval in (0.5, 0.01):
        print(
            f"\n=== poll_interval={poll_interval}s, hold={HOLD_SECONDS * 1000:.0f}ms, "
            f"duration={DURATION_SECONDS}s ==="
        )
        print(f"{'workers':>8} | {'hand-offs':>10} | {'hand-offs/sec':>14}")
        print("-" * 38)
        for n in WORKER_COUNTS:
            total, elapsed = run_one(dsn, n, poll_interval)
            print(f"{n:>8} | {total:>10} | {total / elapsed:>14.2f}")


if __name__ == "__main__":
    main()
