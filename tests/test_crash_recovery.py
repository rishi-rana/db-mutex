"""Crash recovery: a holder that stops heartbeating should be treated as dead.

Simulates a "crash" by acquiring the lock and then killing the heartbeat thread
without releasing the row — exactly what happens when a process is SIGKILLed.
"""

from __future__ import annotations

import time


def _simulate_crash(mutex) -> None:
    """Acquire, then kill the connection/heartbeat without a clean release — as if
    the process died mid-hold.
    """
    core = mutex._sync()
    assert core.try_acquire() is True
    core.stop_heartbeat()  # no more heartbeats will be sent — row goes stale
    # deliberately do NOT call release(): a real crash never gets to run that code


def test_stale_lock_is_not_stolen_before_stale_threshold(mutex_factory):
    crashed = mutex_factory("crash-lock-not-yet-stale")
    _simulate_crash(crashed)

    contender = mutex_factory("crash-lock-not-yet-stale")
    # stale_threshold is 1.2s in the test config; well before that, it should still
    # be considered held.
    assert contender._sync().try_acquire() is False


def test_stale_lock_is_reclaimed_after_stale_threshold(mutex_factory):
    crashed = mutex_factory("crash-lock-goes-stale")
    _simulate_crash(crashed)

    time.sleep(1.5)  # exceed stale_threshold (1.2s)

    contender = mutex_factory("crash-lock-goes-stale")
    assert contender._sync().try_acquire() is True
    assert contender.held is True


def test_alert_fires_after_alert_threshold_but_before_stale_threshold(mutex_factory):
    alerts: list[dict[str, object]] = []

    class RecordingMetrics:
        def alert(self, lock_name, *, holder, seconds_since_heartbeat):
            alerts.append(
                {
                    "lock_name": lock_name,
                    "holder": holder,
                    "seconds_since_heartbeat": seconds_since_heartbeat,
                }
            )

        def acquired(self, *a, **k):
            pass

        def released(self, *a, **k):
            pass

        def contended(self, *a, **k):
            pass

        def stale_reclaimed(self, *a, **k):
            pass

        def heartbeat_latency(self, *a, **k):
            pass

    crashed = mutex_factory("alert-lock")
    _simulate_crash(crashed)

    # alert_threshold=0.6s, stale_threshold=1.2s — poll in that window.
    time.sleep(0.7)
    # The alert fires from whichever instance *discovers* the stale holder while
    # failing to acquire — that's the contender, not the crashed holder itself.
    contender = mutex_factory("alert-lock", metrics=RecordingMetrics())
    assert contender._sync().try_acquire() is False  # not stale yet, just alert-worthy

    assert len(alerts) == 1
    assert alerts[0]["holder"] == crashed.instance_id
    assert alerts[0]["seconds_since_heartbeat"] >= 0.6


def test_reclaimed_lock_reports_previous_holder(mutex_factory):
    reclaims: list[str] = []

    class RecordingMetrics:
        def stale_reclaimed(self, lock_name, *, instance_id, previous_holder):
            reclaims.append(previous_holder)

        def acquired(self, *a, **k):
            pass

        def released(self, *a, **k):
            pass

        def contended(self, *a, **k):
            pass

        def alert(self, *a, **k):
            pass

        def heartbeat_latency(self, *a, **k):
            pass

    crashed = mutex_factory("reclaim-report-lock")
    _simulate_crash(crashed)
    time.sleep(1.5)

    contender = mutex_factory("reclaim-report-lock", metrics=RecordingMetrics())
    assert contender._sync().try_acquire() is True
    assert reclaims == [crashed.instance_id]


def test_original_holder_cannot_release_after_being_reclaimed(mutex_factory):
    from postgres_mutex import LockNotHeldError

    crashed = mutex_factory("release-after-reclaim-lock")
    _simulate_crash(crashed)
    time.sleep(1.5)

    contender = mutex_factory("release-after-reclaim-lock")
    assert contender._sync().try_acquire() is True

    try:
        crashed._sync().release()
        raised = False
    except LockNotHeldError:
        raised = True
    assert raised is True
