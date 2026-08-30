from __future__ import annotations

import contextlib
import os
from collections.abc import Iterator

import pytest
from testcontainers.community.postgres import PostgresContainer

from postgres_mutex import Mutex

POSTGRES_IMAGE = os.environ.get("PG_MUTEX_TEST_POSTGRES_IMAGE", "postgres:16-alpine")


@pytest.fixture(scope="session")
def postgres_container() -> Iterator[PostgresContainer]:
    with PostgresContainer(POSTGRES_IMAGE, driver=None) as pg:
        yield pg


@pytest.fixture(scope="session")
def postgres_dsn(postgres_container: PostgresContainer) -> str:
    return postgres_container.get_connection_url()


@pytest.fixture
def dsn(postgres_dsn: str) -> str:
    return postgres_dsn


def make_mutex(dsn: str, lock_name: str, **kwargs: object) -> Mutex:
    """Build a Mutex with fast intervals so crash-recovery tests don't take minutes."""
    defaults: dict[str, object] = dict(
        heartbeat_interval=0.2,
        alert_threshold=0.6,
        stale_threshold=1.2,
        poll_interval=0.05,
    )
    defaults.update(kwargs)
    m = Mutex(dsn, lock_name, **defaults)  # type: ignore[arg-type]
    m.create_schema()
    return m


@pytest.fixture
def mutex_factory(dsn: str):
    created: list[Mutex] = []

    def _factory(lock_name: str = "test-lock", **kwargs: object) -> Mutex:
        m = make_mutex(dsn, lock_name, **kwargs)
        created.append(m)
        return m

    yield _factory

    for m in created:
        with contextlib.suppress(Exception):
            m.close()
