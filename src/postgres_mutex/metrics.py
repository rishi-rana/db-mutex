"""Metrics hook interface.

postgres_mutex has no hard dependency on any metrics backend. Instead it defines a small
protocol that Prometheus (``prometheus_client``), OpenTelemetry, statsd, or a
homegrown metrics object can all satisfy without postgres_mutex knowing about any of them.

Every method is called synchronously and must not raise — a broken metrics backend
should never take down the lock. ``Mutex`` wraps every call in a best-effort try/except.
"""

from __future__ import annotations

import contextlib
from typing import Protocol, runtime_checkable


@runtime_checkable
class MetricsHook(Protocol):
    """Implement whichever subset of these you care about; unset methods are no-ops.

    A minimal Prometheus adapter, for example, might implement ``acquired`` as
    ``counter.labels(lock_name=lock_name).inc()`` and ``heartbeat_latency`` as
    ``histogram.labels(lock_name=lock_name).observe(seconds)``.
    """

    def acquired(self, lock_name: str, *, instance_id: str) -> None:
        """Called every time this instance successfully acquires the lock."""

    def released(self, lock_name: str, *, instance_id: str) -> None:
        """Called every time this instance cleanly releases the lock."""

    def contended(self, lock_name: str, *, instance_id: str) -> None:
        """Called every time an acquire attempt finds the lock already held."""

    def stale_reclaimed(self, lock_name: str, *, instance_id: str, previous_holder: str) -> None:
        """Called when this instance steals a lock whose holder went stale (>10min)."""

    def alert(self, lock_name: str, *, holder: str, seconds_since_heartbeat: float) -> None:
        """Called when a holder's heartbeat is stale enough to page on-call (>30s)."""

    def heartbeat_latency(self, lock_name: str, *, instance_id: str, seconds: float) -> None:
        """Called after each heartbeat UPDATE with the round-trip latency."""


class NullMetrics:
    """Default no-op metrics hook used when the caller doesn't supply one."""

    def acquired(self, lock_name: str, *, instance_id: str) -> None:
        pass

    def released(self, lock_name: str, *, instance_id: str) -> None:
        pass

    def contended(self, lock_name: str, *, instance_id: str) -> None:
        pass

    def stale_reclaimed(self, lock_name: str, *, instance_id: str, previous_holder: str) -> None:
        pass

    def alert(self, lock_name: str, *, holder: str, seconds_since_heartbeat: float) -> None:
        pass

    def heartbeat_latency(self, lock_name: str, *, instance_id: str, seconds: float) -> None:
        pass


def safe_call(hook: object, method: str, /, **kwargs: object) -> None:
    """Call ``hook.<method>(**kwargs)`` if present, swallowing any exception it raises.

    A user-supplied metrics backend must never be able to break lock acquisition or
    release. If it raises, we drop the metric on the floor rather than propagate.
    """
    fn = getattr(hook, method, None)
    if fn is None:
        return
    with contextlib.suppress(Exception):  # metrics must never break the mutex
        fn(**kwargs)
