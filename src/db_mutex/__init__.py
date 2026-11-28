"""db_mutex: a zero-dependency distributed mutex for your database.

One table, heartbeat-based liveness, automatic recovery from crashed lock holders.
No ZooKeeper, no Redis, no Consul, no etcd — if you already have Postgres or
MySQL, you shouldn't need any of those just to run a job on exactly one instance
at a time.
"""

from .exceptions import DbMutexError, LockAcquisitionTimeout, LockNotHeldError
from .metrics import MetricsHook, NullMetrics
from .mutex import Mutex

__version__ = "0.3.1"

__all__ = [
    "Mutex",
    "DbMutexError",
    "LockAcquisitionTimeout",
    "LockNotHeldError",
    "MetricsHook",
    "NullMetrics",
    "__version__",
]
