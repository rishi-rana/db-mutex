# Benchmarks

Two scripts, both run against a real Postgres instance (no mocking):

- `bench_latency.py` — uncontended acquire()/release() latency (one client, nothing
  competing for the lock).
- `bench_contention.py` — throughput as more instances compete for the same lock.

## Methodology

Both benchmarks were run with Postgres 16 (`postgres:16-alpine`) in a local Docker
container, client and server on the same machine (Apple M-series, 2026), talking over
the Docker-published TCP port — not unix socket, not the same container. This is a
**best-case latency floor**: it isolates protocol and lock-logic overhead from real
network latency. On a real multi-host deployment, add your actual client→Postgres
round-trip time on top of every number here.

```bash
docker run -d --name pgmutex-bench -e POSTGRES_PASSWORD=bench -p 55433:5432 postgres:16-alpine
BENCH_DSN="postgres://postgres:bench@localhost:55433/postgres" python benchmarks/bench_latency.py
BENCH_DSN="postgres://postgres:bench@localhost:55433/postgres" python benchmarks/bench_contention.py
```

## Results

### Uncontended acquisition latency (n=1000, after 100 warmup iterations)

| | mean | p50 | p95 | p99 | max |
|---|---|---|---|---|---|
| raw DB round trip (no heartbeat thread) | 0.556 ms | 0.539 ms | 0.642 ms | 0.711 ms | 0.903 ms |
| public `Mutex.acquire()`+`release()` | 0.579 ms | 0.572 ms | 0.641 ms | 0.732 ms | 0.956 ms |

The gap between the two rows (~20-30µs) is the cost of spinning up and joining the
background heartbeat thread on every acquire/release cycle — negligible next to the
DB round trip itself. Sub-millisecond acquisition is the expected floor for "one
`SELECT ... FOR UPDATE` + one `INSERT` in an explicit transaction" on a local
connection; expect single-digit milliseconds once real network latency to Postgres is
in the loop.

### Throughput under contention

N worker threads (each its own `Mutex` / connection, standing in for N separate
service instances) compete continuously for one lock for 5 seconds. Each successful
acquisition holds the lock for a simulated 5ms critical section, then releases.

**`poll_interval=0.5` (the library default):**

| workers | hand-offs | hand-offs/sec |
|---|---|---|
| 1  | 525 | 104.88 |
| 2  | 541 | 106.46 |
| 4  | 534 | 105.27 |
| 8  | 533 | 104.63 |
| 16 | 532 | 104.40 |
| 32 | 538 | 104.27 |

**`poll_interval=0.01`:**

| workers | hand-offs | hand-offs/sec |
|---|---|---|
| 1  | 529 | 105.56 |
| 2  | 542 | 108.19 |
| 4  | 559 | 111.67 |
| 8  | 643 | 128.05 |
| 16 | 656 | 130.67 |
| 32 | 585 | 116.60 |

The first result is the interesting one, and it's not what you'd naively guess: at
the default 0.5s poll interval, throughput is **flat at ~105 hand-offs/sec regardless
of worker count** — 1 worker and 32 workers perform almost identically. A single
poller checking every 500ms would only average one check every 250ms; the reason 32
pollers don't wait anywhere near that long is that they're not synchronized — their
poll phases are spread across the interval, so the time until *some* poller notices a
release shrinks with worker count (order statistics on the minimum of N roughly-
uniform phases). Aggregate poll rate across N instances compensates for a slow
per-instance interval. This is why the library defaults to a fairly relaxed 0.5s
poll interval rather than something aggressive: for workloads with more than a
handful of competing instances, it costs you almost nothing.

At `poll_interval=0.01`, throughput does improve — up to ~130/sec at 8-16 workers,
closer to the ~200/sec theoretical ceiling set by the 5ms hold time — but it tapers
off by 32 workers as the aggregate polling load itself (32 workers × 100 checks/sec
= 3,200 acquire attempts/sec, each a `SELECT ... FOR UPDATE`) starts adding
measurable load back onto Postgres. Tighter polling helps hand-off latency up to a
point, then becomes its own tax.

**Takeaway:** don't reach for a tiny `poll_interval` by default — it doesn't buy as
much as intuition suggests once you have more than one or two contenders, and it
costs extra load on Postgres. Only tune it down if you've measured that a specific
low-contender workload needs faster hand-off than the default gives you.
