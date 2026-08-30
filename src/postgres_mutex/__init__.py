"""postgres_mutex: a zero-dependency distributed mutex for Postgres.

One table, heartbeat-based liveness, automatic recovery from crashed lock holders.
No ZooKeeper, no Redis, no Consul, no etcd — if you already have Postgres, you
shouldn't need any of those just to run a job on exactly one instance at a time.
"""

from .exceptions import LockAcquisitionTimeout, LockNotHeldError, PgMutexError
from .metrics import MetricsHook, NullMetrics
from .mutex import Mutex

__version__ = "0.1.0"

__all__ = [
    "Mutex",
    "PgMutexError",
    "LockAcquisitionTimeout",
    "LockNotHeldError",
    "MetricsHook",
    "NullMetrics",
    "__version__",
]
