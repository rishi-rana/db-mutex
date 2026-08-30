"""Uncontended acquisition latency.

Measures the full public-API acquire()/release() cycle (context manager enter +
exit) with nothing else competing for the lock — this is the floor latency a
caller pays just to take and release the mutex, no contention involved.

Also reports the raw DB round trip alone (bypassing the background heartbeat
thread's start/stop bookkeeping the public API does on every cycle), so the
thread overhead's contribution to the public-API number is visible rather than
hidden inside one blended figure.

Usage: BENCH_DSN=postgres://... python benchmarks/bench_latency.py
"""

from __future__ import annotations

import os
import statistics
import time

from postgres_mutex import Mutex

ITERATIONS = 1000
WARMUP = 100


def percentile(sorted_samples: list[float], p: float) -> float:
    idx = min(int(len(sorted_samples) * p), len(sorted_samples) - 1)
    return sorted_samples[idx]


def report(label: str, samples: list[float]) -> None:
    samples = sorted(samples)
    print(f"\n{label} (n={len(samples)})")
    print(f"  mean = {statistics.mean(samples) * 1000:.3f} ms")
    print(f"  p50  = {percentile(samples, 0.50) * 1000:.3f} ms")
    print(f"  p95  = {percentile(samples, 0.95) * 1000:.3f} ms")
    print(f"  p99  = {percentile(samples, 0.99) * 1000:.3f} ms")
    print(f"  max  = {max(samples) * 1000:.3f} ms")


def bench_public_api(dsn: str) -> None:
    mutex = Mutex(
        dsn=dsn,
        lock_name="bench-latency-public",
        heartbeat_interval=30,
        alert_threshold=60,
        stale_threshold=120,
    )
    mutex.create_schema()

    for _ in range(WARMUP):
        with mutex.acquire(blocking=False) as acquired:
            assert acquired

    samples = []
    for _ in range(ITERATIONS):
        start = time.perf_counter()
        with mutex.acquire(blocking=False) as acquired:
            assert acquired
        samples.append(time.perf_counter() - start)

    mutex.close()
    report("Mutex.acquire()+release() [public API, incl. heartbeat-thread start/stop]", samples)


def bench_raw_round_trip(dsn: str) -> None:
    mutex = Mutex(
        dsn=dsn,
        lock_name="bench-latency-raw",
        heartbeat_interval=30,
        alert_threshold=60,
        stale_threshold=120,
    )
    mutex.create_schema()
    core = mutex._sync()

    for _ in range(WARMUP):
        assert core.try_acquire()
        core.release()

    samples = []
    for _ in range(ITERATIONS):
        start = time.perf_counter()
        assert core.try_acquire()
        core.release()
        samples.append(time.perf_counter() - start)

    mutex.close()
    report("raw try_acquire()+release() [DB round trip only, no heartbeat thread]", samples)


def main() -> None:
    dsn = os.environ["BENCH_DSN"]
    print(f"iterations={ITERATIONS} warmup={WARMUP}")
    bench_raw_round_trip(dsn)
    bench_public_api(dsn)


if __name__ == "__main__":
    main()
