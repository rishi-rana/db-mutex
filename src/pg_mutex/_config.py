"""Configuration and validation for a Mutex instance."""

from __future__ import annotations

import re
import socket
import uuid
from dataclasses import dataclass, field

_VALID_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def default_instance_id() -> str:
    """A reasonably unique, human-traceable default: ``<hostname>-<8 hex chars>``."""
    return f"{socket.gethostname()}-{uuid.uuid4().hex[:8]}"


@dataclass(frozen=True)
class MutexConfig:
    """Validated, immutable configuration for one lock.

    The dual-threshold defaults (30s alert / 600s auto-release) match the design
    rationale in the project README: a single timeout forces a choice between
    releasing too eagerly (handing the lock to another instance that hits the same
    slow-processing problem) or too slowly (leaving a crashed holder's job undone
    for ages). The alert window gives on-call a chance to intervene before the
    system self-heals.
    """

    lock_name: str
    instance_id: str = field(default_factory=default_instance_id)
    table: str = "mutex_lock"
    heartbeat_interval: float = 10.0
    alert_threshold: float = 30.0
    stale_threshold: float = 600.0
    poll_interval: float = 0.5

    def __post_init__(self) -> None:
        if not self.lock_name or len(self.lock_name) > 64:
            raise ValueError("lock_name must be non-empty and <= 64 characters")
        if not self.instance_id or len(self.instance_id) > 64:
            raise ValueError("instance_id must be non-empty and <= 64 characters")
        if not _VALID_IDENTIFIER.match(self.table):
            raise ValueError(f"invalid table name: {self.table!r}")
        if not (0 < self.heartbeat_interval < self.alert_threshold < self.stale_threshold):
            raise ValueError(
                "require 0 < heartbeat_interval < alert_threshold < stale_threshold "
                f"(got {self.heartbeat_interval}, {self.alert_threshold}, "
                f"{self.stale_threshold})"
            )
        if self.poll_interval <= 0:
            raise ValueError("poll_interval must be > 0")
