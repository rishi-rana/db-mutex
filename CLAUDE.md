# db-mutex — Project Context

## What this project is

`db-mutex` is a zero-dependency distributed mutex for Postgres or MySQL. One table, heartbeat-based liveness, automatic recovery from crashed lock holders. No ZooKeeper, no Redis, no Consul, no etcd.

**Elevator pitch:** A distributed lock you can add to any Postgres- or MySQL-backed service in five minutes, without introducing new infrastructure.

## Why it exists

Every backend engineer eventually needs "run this job on exactly one instance at a time" (leader election, scheduled jobs, poller coordination, singleton workers). The common answers all require heavy dependencies:

- **ZooKeeper / Consul / etcd** — new infra to operate
- **Redis Redlock** — controversial correctness debates, still a new dependency
- **`SELECT FOR UPDATE`** — blocks other queries, doesn't survive crashes cleanly

If you already have Postgres, you shouldn't need any of those.

## Core design decisions

### 1. Single-row lock table with UNIQUE constraint

```sql
CREATE TABLE mutex_lock (
  lock_name      VARCHAR(64) NOT NULL,
  locked         INT NOT NULL DEFAULT 1,
  instance_id    VARCHAR(64) NOT NULL,
  last_heartbeat TIMESTAMP NOT NULL,
  acquired_at    TIMESTAMP NOT NULL,
  CONSTRAINT uq_mutex_lock UNIQUE (locked, lock_name),
  CONSTRAINT chk_locked CHECK (locked = 1)
);
```

The `UNIQUE(locked, lock_name)` + `CHECK (locked = 1)` combination means only one row per lock name can ever exist. Whoever inserts wins. No CAS complexity, no race conditions — the DB constraint enforces mutual exclusion.

### 2. Heartbeat every 10 seconds

The lock holder updates `last_heartbeat` periodically. This lets other instances detect a crashed holder.

### 3. Dual-threshold stale lock handling

**This is the non-obvious design decision** — most tutorials use a single timeout, which is wrong.

- **30 seconds without heartbeat** → emit alert to on-call (investigate: slow or crashed?)
- **10 minutes without heartbeat** → auto-release (safe to assume crash)

Blindly releasing after 30s could hand the lock to another instance that hits the same slow-processing problem. The alert window gives engineers time to investigate before the system self-heals.

### 4. Clean shutdown deletes the row

On graceful shutdown, delete the lock row so the next instance can acquire immediately without waiting for the 10-minute timeout.

## API shape (target)

```python
# Python — context manager
from db_mutex import Mutex

mutex = Mutex(dsn="postgres://...", lock_name="nightly-report-job")

with mutex.acquire(blocking=False) as acquired:
    if acquired:
        run_the_job()
    else:
        log.info("another instance is running the job")
```

```python
# Async variant
async with mutex.acquire_async(blocking=True, timeout=30):
    await run_the_job_async()
```

```python
# Decorator ergonomics
@mutex.singleton("nightly-report-job")
def run_the_job(): ...
```

## What ships in v1

1. Core `acquire` / `release` / `heartbeat` API (sync + async)
2. Context manager and decorator ergonomics
3. Postgres support (MySQL later)
4. Configurable thresholds (dual-threshold stale handling as the default)
5. Metrics hook (Prometheus / OpenTelemetry compatible)
6. Tests covering:
    - Normal acquire / release
    - Crash recovery (holder dies, stale detection kicks in)
    - Contention (many instances competing)
    - Clock skew resilience
    - Network partition simulation
7. README with:
    - 5-line quickstart
    - "Why not X?" comparison table (Redlock, ShedLock, `SELECT FOR UPDATE`, ZooKeeper)
    - Explicit discussion of failure modes
    - Benchmarks: acquisition latency, throughput under contention

## What NOT to build (v1 non-goals)

- No fencing tokens (add in v2 if requested)
- No read/write locks (single mutex only)
- No lock hierarchies
- No cross-database coordination
- No SQLite (no path to real concurrent multi-process locking there)

## Backends (added post-v1)

MySQL (>= 8.0.16, for enforced `CHECK` constraints) shipped as a second backend
behind the same `Mutex` API — one package, pluggable backends, not a sibling
package — selected via `backend="postgres"|"mysql"` or sniffed from the `dsn`
scheme. Postgres remains the reference backend and the default. See
`src/db_mutex/backends/` for the per-backend SQL dialect and driver code, and
`src/db_mutex/backends/_core.py` for the shared heartbeat/acquire control flow
both backends run through (so they can't drift apart on locking logic). MySQL
drivers: PyMySQL (sync), asyncmy (async) — both optional extras
(`db-mutex[mysql]` / `[mysql-async]`). Pool mode (`pool=`/`async_pool=`) is
supported via `db_mutex.backends.mysql.pool` (`create_sync_pool` wraps DBUtils'
`PooledDB`, which already matches the pool protocol as-is; `create_async_pool`
adapts asyncmy's `acquire()`/`release()` pool to the `.connection()` shape the
protocol expects) — `[mysql-pool]` extra for the sync side.

**Capability parity is a hard requirement, not an optional nice-to-have**: every
backend db-mutex supports must offer the same capabilities as the others —
sync + async, `dsn` + `pool`/`async_pool`, the full dual-threshold crash-recovery
behavior — proven by the *same* parametrized test suite running unmodified
against it (see `tests/conftest.py`'s `backend` fixture), not a backend-specific
subset with the gaps documented away. A new backend's plan must account for this
up front; don't defer a capability "for later" the way MySQL pool mode briefly
was.

## Language & packaging

- **Language:** Python (or Go — decide before starting)
- **Python packaging:** `pyproject.toml`, publish to PyPI as `db-mutex`
- **Min supported:** Python 3.10+, Postgres 12+
- **Postgres driver:** `psycopg` (v3) for sync, `asyncpg` for async — or a single driver with both APIs

## Code style

- Type-hinted throughout (`mypy --strict` passes)
- Single-file core implementation (readability matters — many engineers will read the source before installing)
- Aggressive docstrings on public API
- Tests use `pytest` + real Postgres (via `testcontainers`), no mocking of the DB

## CI expectations

- GitHub Actions: lint (`ruff`), type-check (`mypy`), tests against Postgres
  12/14/16 and MySQL 8.0/8.4 (matrix product with supported Python versions)
- Coverage threshold: 90%+ on core module
- All PRs require green CI

## Launch plan (informs what to build)

The project's success = adoption, so v1 should be built with launch-day polish:

1. Ship polished v1 → PyPI + tagged GitHub release
2. Companion technical article: *"Why we replaced ZooKeeper with a Postgres table"* — publish on personal blog + submit to Hacker News, Lobsters, r/programming
3. Cross-post to DEV.to and Hashnode
4. Submit lightning talk proposals to PyCon / SREcon / local meetups

**Target adoption trajectory:** 500–2,000 stars in the first month if the HN launch article lands well.

## Background context (why I'm building this)

Contributing to open-source infrastructure I use daily. The design comes from a production webhook delivery system where a DB-based mutex replaced a heavier coordination layer. See related article: *"Designing a High-Throughput Webhook Delivery System at Scale."*

## Ways Claude Code can help

- Draft the initial `pyproject.toml` and repo skeleton
- Implement the core `Mutex` class with the design above
- Write the test suite (especially the crash-recovery and contention tests)
- Draft the README, including the "Why not X?" comparison table
- Set up GitHub Actions CI
- Benchmark against alternatives (Redlock, ShedLock) and produce comparison numbers
- Draft the launch article for Hacker News

## Open questions to resolve before coding

1. Python or Go? (impacts everything downstream)
2. Sync-only, async-only, or both in v1?
3. Single-file implementation or modular from day 1?
4. `psycopg` v3 or SQLAlchemy Core for DB access?