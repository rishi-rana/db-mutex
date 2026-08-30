# You Don't Need ZooKeeper for Distributed Locking — Just the Postgres You Already Have

Every backend eventually needs the same primitive: run this job on exactly one
instance at a time. A nightly report. A poller that shouldn't fire twice. A
reconciliation job that would corrupt data if two copies raced each other. The
need is boring and universal, which is exactly why it's strange how heavy the
usual answers are.

To be precise about scope up front: ZooKeeper does a lot more than this —
service discovery, config distribution, group membership, general-purpose
coordination primitives. This isn't a case study in replacing ZooKeeper
wholesale. It's about the one slice of what it's often reached for —
"make sure only one instance of this job runs at a time" — and why that
one slice doesn't need a coordination service at all if you already run a
database.

I ran into this building a high-throughput webhook delivery system. Multiple
dispatcher instances pulled from a shared queue, and a handful of jobs — retry
sweeps, dead-letter reconciliation, per-tenant rate-limit resets — needed a
single owner at a time, not five instances stepping on each other. Nothing
else about the system needed coordinating — no service discovery, no shared
config, no cluster membership — just this one lock. And yet the "correct"
answers people reach for by default all involve infrastructure sized for a
much bigger problem:

- **ZooKeeper / Consul / etcd** — solid, battle-tested, and a second
  distributed system to operate, monitor, and page someone about at 3am,
  just so a cron-ish job doesn't double-fire. All of it earns its keep if
  you need service discovery or cluster coordination too. None of it earns
  its keep if locking is the *only* thing you need.
- **Redis Redlock** — if you already run Redis, tempting. But Redlock's
  correctness under partition and clock skew has been
  [litigated in public](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html)
  for years, and we didn't want to relitigate it ourselves in an incident
  review.
- **`SELECT ... FOR UPDATE`** — fine for a lock held for the duration of one
  transaction. Wrong shape for "hold this for the next 20 minutes while a job
  runs" — it blocks other queries and doesn't degrade gracefully when a
  connection just hangs.

We already had Postgres. Every service already talked to it. The job that
needed coordinating was itself writing to Postgres. Standing up a
coordination service to get one primitive — mutual exclusion — out of a tool
built for a much broader job felt backwards when the database that was
already sitting underneath everything could give us that one primitive
directly. So instead
of reaching outward for more infrastructure, we looked at what the
infrastructure we already had could do.

## The insight: let a UNIQUE constraint be the mutex

The entire mechanism is one table:

```sql
CREATE TABLE mutex_lock (
  lock_name      VARCHAR(64) NOT NULL,
  locked         INT NOT NULL DEFAULT 1,
  instance_id    VARCHAR(64) NOT NULL,
  last_heartbeat TIMESTAMPTZ NOT NULL,
  acquired_at    TIMESTAMPTZ NOT NULL,
  CONSTRAINT uq_mutex_lock UNIQUE (locked, lock_name),
  CONSTRAINT chk_locked CHECK (locked = 1)
);
```

`UNIQUE(locked, lock_name)` plus `CHECK (locked = 1)` means at most one row can
ever exist for a given `lock_name` — the constant `locked = 1` column is a
trick to make the whole row itself unique-or-nothing. Acquiring the lock is
just: try to insert a row. Whoever's `INSERT` lands first wins, and Postgres's
own MVCC and constraint machinery is what enforces it — not application code,
not a CAS retry loop, not a lease algorithm we had to get right ourselves.
There is no more elegant lock than "the database physically will not let a
second row exist."

Releasing is a `DELETE`. That's the whole happy path.

## The part that isn't the happy path

The happy path is trivial. Distributed locks are hard because of what happens
when a holder disappears without releasing — the process gets OOM-killed, the
node reboots, the network partitions. Something has to notice and take the
lock back, or the system deadlocks forever waiting for a process that no
longer exists.

The standard fix is a heartbeat: the holder periodically touches a timestamp,
and anyone else can steal the lock once that timestamp goes stale. Almost
every tutorial-grade implementation of this uses **one timeout** — heartbeat
older than N seconds, lock is up for grabs.

That single timeout is a mistake, and it's a mistake that only shows up under
load, which is exactly when you can't afford it.

Here's the failure mode: your holder isn't dead, it's just slow — a GC pause,
a lock-contended query, a noisy neighbor on the same host. Heartbeat misses
the timeout. Another instance reclaims the lock and starts the same
expensive, slow operation. If the slowness was caused by system-wide load
rather than something specific to that one process, the new holder hits the
exact same wall, misses its own heartbeat, and a third instance takes over.
You now have a livelock where the lock ping-pongs between instances and the
job never actually finishes — and from the outside it looks like "the lock is
broken," when actually the lock did exactly what it was configured to do.

The fix we landed on is two thresholds instead of one:

- **30 seconds without a heartbeat** → emit an alert. Don't touch the lock.
  This is a signal for a human: is the holder dead, or just slow? You have a
  window to look before anything happens.
- **10 minutes without a heartbeat** → now it's safe to assume the holder is
  actually gone, and another instance is allowed to reclaim the row outright.

The 30-second alert threshold doesn't change the lock's behavior at all — it
exists purely so a human finds out before the system self-heals, instead of
finding out after, when the ping-pong has already happened three times and
someone's asking why the nightly job ran on four instances at once. The
10-minute auto-release threshold is the actual safety net, set long enough
that transient slowness almost never crosses it.

Two numbers instead of one. It costs nothing to implement — it's the same
heartbeat column, just read with two comparisons instead of one — and it's
the difference between a lock that degrades gracefully under load and one
that amplifies the load that's already hurting you.

## One subtlety: whose clock is it anyway

A design that compares "now" to a stored timestamp has an obvious failure
mode: whose "now"? If the client computes staleness using its own wall clock
and sends that to the database, then clock skew between instances — or a
single instance's clock jumping during an NTP correction — can make a
perfectly healthy lock look stale, or a genuinely stale lock look fine.

The fix is to never let a client clock enter the comparison at all. Every
staleness check runs `now() - last_heartbeat` as a single expression
evaluated inside one Postgres statement:

```sql
SELECT instance_id, EXTRACT(EPOCH FROM (now() - last_heartbeat)) AS seconds_since_heartbeat
FROM mutex_lock
WHERE lock_name = %(lock_name)s
FOR UPDATE
```

`now()` here is the database server's clock, computed at execution time on
the server. No client ever sends "I think it's currently X" — the comparison
never leaves Postgres. It doesn't matter if two competing instances have
clocks that are seconds apart, or if one of them just had its clock stepped
backward; the only clock the algorithm ever consults is the one clock all of
them already have to agree on to make writes durable in the first place.

## What it actually costs

"It's just a table" is a nice pitch, but it's only worth something if the
numbers back it up. Everything below is measured against a real Postgres 16
instance (Docker, local machine, client and server on the same box — see
[`benchmarks/`](https://github.com/rishi-rana/postgres-mutex/tree/main/benchmarks)
for the full methodology and reproduction steps); treat these as a best-case
floor, not a promise, since real deployments have real network latency between
client and database.

**Uncontended acquire + release**, 1000 iterations after warmup:

| metric | mean | p50 | p95 | p99 |
| --- | --- | --- | --- | --- |
| raw DB round trip | 0.556 ms | 0.539 ms | 0.642 ms | 0.711 ms |
| public API (`acquire()`+`release()`) | 0.579 ms | 0.572 ms | 0.641 ms | 0.732 ms |

Sub-millisecond, as you'd hope for one `SELECT ... FOR UPDATE` plus one
`INSERT` in an explicit transaction. The public API adds ~20-30µs on top for
spinning up and tearing down the background heartbeat thread — noise.

**Throughput under contention** is the more interesting number, and it wasn't
what I expected going in. N worker threads, each its own connection standing
in for a separate service instance, compete for one lock continuously for 5
seconds; every winner holds it for a simulated 5ms critical section.

At the library's default `poll_interval` of 0.5 seconds:

| workers | hand-offs/sec |
| --- | --- |
| 1 | 104.9 |
| 4 | 105.3 |
| 8 | 104.6 |
| 16 | 104.4 |
| 32 | 104.3 |

Flat. One competing instance and thirty-two perform identically. My first
assumption was that a 500ms poll interval would badly throttle hand-off speed
under contention — a single poller checking every half-second averages a
250ms wait after a release. But thirty-two pollers aren't synchronized; their
check-in times are spread across that window, so the time until *any one of
them* notices a release shrinks as you add more of them. Aggregate polling
frequency across N independent instances compensates for a relaxed
per-instance interval. This is precisely why 0.5s is a reasonable default
instead of something aggressive — for any workload with more than a couple of
competing instances, it's costing you almost nothing.

Dropping to `poll_interval=0.01` does help — up to ~130 hand-offs/sec at 8-16
workers, closer to the ~200/sec ceiling the 5ms hold time sets — but it tapers
off by 32 workers, where the polling itself (32 × 100 checks/sec = 3,200
acquire attempts/sec hitting Postgres) starts adding its own load back onto
the thing you're trying to make faster. Tighter polling helps up to a point
and then becomes its own tax. Don't reach for it as a default; tune it only
after measuring that a specific low-contender workload actually needs faster
hand-off.

## What you don't get

This is deliberately a mutex, not a coordination service. It doesn't do
fencing tokens, so a reclaimed lock doesn't hand the new holder cryptographic
proof the old one is really gone — if a "dead" holder resumes writing after
being reclaimed, that's on the caller to guard against (a heartbeat call
after being reclaimed raises immediately, which is the tool's only line of
defense here). No read/write locks, no lock hierarchies, no cross-database
coordination. If you need any of that, you need ZooKeeper or etcd, and you
should use them — they solve a harder problem than this does. What we needed
was "run this job once," and reaching for a full coordination service to get
that felt like renting a warehouse to store a bicycle.

## Try it

The library is [postgres-mutex](https://github.com/rishi-rana/postgres-mutex),
on PyPI as [`postgres-mutex`](https://pypi.org/project/postgres-mutex/):

```bash
pip install postgres-mutex
```

```python
from postgres_mutex import Mutex

mutex = Mutex(dsn="postgres://...", lock_name="nightly-report-job")

with mutex.acquire(blocking=False) as acquired:
    if acquired:
        run_the_job()
    else:
        log.info("another instance is running the job")
```

Sync and async both work, there's a `@mutex.singleton` decorator if you want
to skip the `if acquired` branch entirely, and a metrics hook if you want to
wire the 30-second alert into whatever pages your team. It's one table and
zero new infrastructure. If you already run Postgres, that's the whole
dependency list.

Repo, README, and the full design rationale (failure modes, "why not X" in
more detail, dual-threshold defaults) are at
[github.com/rishi-rana/postgres-mutex](https://github.com/rishi-rana/postgres-mutex).
