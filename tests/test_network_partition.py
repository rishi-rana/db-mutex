"""Network partition simulation.

A network partition is: the holder process is still alive, but its heartbeats can't
reach Postgres. From the outside, that's indistinguishable from a crash — the
dual-threshold stale logic can't tell the difference and shouldn't try to. What's
distinct about a partition (vs. a hard crash) is that the original holder is still
running and will eventually try to heartbeat again once the network heals; that
attempt must fail loudly rather than silently believing it still holds the lock.

(An earlier version of this test used `docker pause` on the Postgres container to
simulate the outage. That doesn't work: pausing only freezes the container's
processes, not the network — any heartbeat already in flight sits in the OS socket
buffer and gets processed the instant the container unpauses, silently refreshing
the holder's heartbeat and defeating the simulated outage. Suppressing heartbeats
client-side, as below, is what an actual dropped-packet partition looks like from
Postgres's point of view.)
"""

from __future__ import annotations

import time

import pytest

from postgres_mutex import LockNotHeldError


def test_short_partition_heals_before_stale_threshold(mutex_factory):
    """The holder's heartbeats stop reaching the DB, but for less than
    stale_threshold. Once the "network heals" and heartbeats resume, the holder
    should still own the lock — nobody else was allowed to steal it.
    """
    holder = mutex_factory("partition-lock")
    core = holder._sync()
    assert core.try_acquire() is True
    core.start_heartbeat()

    core.stop_heartbeat()  # simulate: heartbeats no longer reach the DB
    time.sleep(0.5)  # shorter than stale_threshold (1.2s)

    contender = mutex_factory("partition-lock")
    assert contender._sync().try_acquire() is False  # not stale yet

    # network "heals" — the still-alive holder resumes heartbeating successfully
    core.heartbeat()
    core.release()


def test_long_partition_allows_reclaim_then_original_holder_detects_loss(
    mutex_factory,
):
    """The partition outlasts stale_threshold: another instance reclaims the lock.
    When the original holder's heartbeats resume (network healed), it must find out
    it no longer holds the lock rather than keep operating under a false assumption.
    """
    holder = mutex_factory("long-partition-lock")
    core = holder._sync()
    assert core.try_acquire() is True
    core.start_heartbeat()

    core.stop_heartbeat()  # simulate: heartbeats no longer reach the DB
    time.sleep(1.5)  # longer than stale_threshold (1.2s)

    contender = mutex_factory("long-partition-lock")
    assert contender._sync().try_acquire() is True

    # network "heals" — the original holder tries to heartbeat again and must be
    # told, unambiguously, that it no longer holds the lock.
    with pytest.raises(LockNotHeldError):
        core.heartbeat()
