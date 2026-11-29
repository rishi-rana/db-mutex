# Benchmarks

Two scripts, run against real Postgres and MySQL instances (no mocking):

- `bench_latency.py` — uncontended acquire()/release() latency (one client, nothing
  competing for the lock).
- `bench_contention.py` — throughput as more instances compete for the same lock.

Both scripts are backend-agnostic — pointing `BENCH_DSN` at a `postgres://` or
`mysql://` dsn exercises the matching backend through the same public `Mutex` API,
no separate script per backend.

## Methodology

Run 2026-11-28 with Postgres 16 (`postgres:16-alpine`) and MySQL 8.0 (`mysql:8.0`),
each in its own local Docker container, client and server on the same machine (Apple
M-series), talking over the Docker-published TCP port — not unix socket, not the same
container. This is a **best-case latency floor**: it isolates protocol and
lock-logic overhead from real network latency. On a real multi-host deployment, add
your actual client→database round-trip time on top of every number here.

```bash
docker run -d --name pgmutex-bench -e POSTGRES_PASSWORD=bench -p 55433:5432 postgres:16-alpine
BENCH_DSN="postgres://postgres:bench@localhost:55433/postgres" python benchmarks/bench_latency.py
BENCH_DSN="postgres://postgres:bench@localhost:55433/postgres" python benchmarks/bench_contention.py

docker run -d --name mysqlmutex-bench -e MYSQL_ROOT_PASSWORD=bench -e MYSQL_DATABASE=bench -p 33066:3306 mysql:8.0
BENCH_DSN="mysql://root:bench@localhost:33066/bench" python benchmarks/bench_latency.py
BENCH_DSN="mysql://root:bench@localhost:33066/bench" python benchmarks/bench_contention.py
```

## Results

### Uncontended acquisition latency (n=1000, after 100 warmup iterations)

**Postgres:**

| | mean | p50 | p95 | p99 | max |
|---|---|---|---|---|---|
| raw DB round trip (no heartbeat thread) | 0.666 ms | 0.645 ms | 0.858 ms | 1.177 ms | 1.762 ms |
| public `Mutex.acquire()`+`release()` | 0.707 ms | 0.699 ms | 0.869 ms | 1.197 ms | 1.689 ms |

**MySQL:**

| | mean | p50 | p95 | p99 | max |
|---|---|---|---|---|---|
| raw DB round trip (no heartbeat thread) | 2.085 ms | 2.048 ms | 2.554 ms | 2.970 ms | 4.335 ms |
| public `Mutex.acquire()`+`release()` | 2.310 ms | 2.225 ms | 2.986 ms | 4.931 ms | 9.714 ms |

The gap between the two rows within each backend (tens of µs) is the cost of
spinning up and joining the background heartbeat thread on every acquire/release
cycle — negligible next to the DB round trip itself, on both backends.

The ~3x gap *between* backends is not a lock-logic difference — both backends run
the identical "SELECT ... FOR UPDATE, then branch, then INSERT/UPDATE, inside one
explicit transaction" sequence (see `backends/*/_sql.py`). It lines up with the
driver choice on each side: psycopg ships a C-accelerated binary extension by
default, while PyMySQL is pure Python. If MySQL latency matters for your workload,
consider benchmarking `mysqlclient` (the C-extension MySQL driver) against your own
setup — `db-mutex` doesn't currently support it, but the backend-abstraction layer
means it could be added as a sibling to the PyMySQL-based sync core without touching
locking logic.

Sub-millisecond acquisition (Postgres) to low-single-digit-millisecond (MySQL) is the
expected floor for this query shape on a local connection; expect real network
round-trip time added on top for an actual multi-host deployment.

### Throughput under contention

N worker threads (each its own `Mutex` / connection, standing in for N separate
service instances) compete continuously for one lock for 5 seconds. Each successful
acquisition holds the lock for a simulated 5ms critical section, then releases.

**Postgres, `poll_interval=0.5` (the library default):**

| workers | hand-offs | hand-offs/sec |
|---|---|---|
| 1  | 509 | 101.68 |
| 2  | 506 | 99.75 |
| 4  | 478 | 94.11 |
| 8  | 485 | 95.34 |
| 16 | 496 | 97.27 |
| 32 | 507 | 98.34 |

**Postgres, `poll_interval=0.01`:**

| workers | hand-offs | hand-offs/sec |
|---|---|---|
| 1  | 491 | 98.00 |
| 2  | 511 | 101.77 |
| 4  | 580 | 115.52 |
| 8  | 644 | 128.26 |
| 16 | 653 | 130.15 |
| 32 | 586 | 116.69 |

**MySQL, `poll_interval=0.5` (the library default):**

| workers | hand-offs | hand-offs/sec |
|---|---|---|
| 1  | 543 | 108.38 |
| 2  | 540 | 106.58 |
| 4  | 536 | 105.54 |
| 8  | 545 | 107.20 |
| 16 | 543 | 106.03 |
| 32 | 546 | 106.47 |

**MySQL, `poll_interval=0.01`:**

| workers | hand-offs | hand-offs/sec |
|---|---|---|
| 1  | 542 | 108.25 |
| 2  | 547 | 109.09 |
| 4  | 557 | 110.79 |
| 8  | 571 | 113.73 |
| 16 | 583 | 116.10 |
| 32 | 590 | 117.38 |

At the default 0.5s poll interval, throughput on **both backends is flat at
~100-110 hand-offs/sec regardless of worker count** — 1 worker and 32 workers
perform almost identically. A single poller checking every 500ms would only
average one check every 250ms; the reason many pollers don't wait anywhere near
that long is that they're not synchronized — their poll phases are spread across
the interval, so the time until *some* poller notices a release shrinks with worker
count (order statistics on the minimum of N roughly-uniform phases). Aggregate poll
rate across N instances compensates for a slow per-instance interval. This is why
the library defaults to a fairly relaxed 0.5s poll interval rather than something
aggressive: for workloads with more than a handful of competing instances, it costs
you almost nothing.

At `poll_interval=0.01`, Postgres throughput scales up noticeably (to ~130/sec at
8-16 workers, closer to the ~200/sec theoretical ceiling set by the 5ms hold time)
before tapering off at 32 workers as the aggregate polling load itself (32 workers
× 100 checks/sec = 3,200 acquire attempts/sec, each a `SELECT ... FOR UPDATE`)
starts adding measurable load back onto the database. MySQL shows the same
direction of effect but a smaller magnitude (up to ~117/sec) — consistent with its
higher per-operation latency eating further into the same 5-second window before
tapering off.

**Takeaway:** don't reach for a tiny `poll_interval` by default — it doesn't buy as
much as intuition suggests once you have more than one or two contenders, and it
costs extra load on the database. Only tune it down if you've measured that a
specific low-contender workload needs faster hand-off than the default gives you.
