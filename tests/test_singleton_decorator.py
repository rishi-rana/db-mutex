from __future__ import annotations


def test_singleton_runs_when_lock_is_free(mutex_factory):
    mutex = mutex_factory("singleton-free")
    calls: list[int] = []

    @mutex.singleton(blocking=False)
    def job() -> str:
        calls.append(1)
        return "ran"

    assert job() == "ran"
    assert calls == [1]
    assert mutex.held is False  # released automatically after the call


def test_singleton_skips_when_lock_is_held_elsewhere(mutex_factory):
    holder = mutex_factory("singleton-contended")
    contender = mutex_factory("singleton-contended")
    calls: list[int] = []

    @contender.singleton(blocking=False)
    def job() -> str:
        calls.append(1)
        return "ran"

    with holder.acquire(blocking=False) as acquired:
        assert acquired
        result = job()

    assert result is None
    assert calls == []


def test_singleton_with_explicit_lock_name_creates_sibling(mutex_factory):
    mutex = mutex_factory("base-lock")
    other = mutex_factory("nightly-report-job")
    calls: list[int] = []

    @mutex.singleton("nightly-report-job", blocking=False)
    def job() -> None:
        calls.append(1)

    with other.acquire(blocking=False) as acquired:
        assert acquired
        job()  # should be blocked — same lock_name as `other`, different from mutex's own

    assert calls == []

    job()  # now free
    assert calls == [1]
