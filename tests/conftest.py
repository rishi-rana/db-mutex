from __future__ import annotations

import contextlib
import os
from collections.abc import Iterator

import pytest
from testcontainers.community.mysql import MySqlContainer
from testcontainers.community.postgres import PostgresContainer

from db_mutex import Mutex

POSTGRES_IMAGE = os.environ.get("PG_MUTEX_TEST_POSTGRES_IMAGE", "postgres:16-alpine")
MYSQL_IMAGE = os.environ.get("PG_MUTEX_TEST_MYSQL_IMAGE", "mysql:8")


@pytest.fixture(scope="session")
def postgres_container() -> Iterator[PostgresContainer]:
    with PostgresContainer(POSTGRES_IMAGE, driver=None) as pg:
        yield pg


@pytest.fixture(scope="session")
def mysql_container() -> Iterator[MySqlContainer]:
    with MySqlContainer(MYSQL_IMAGE) as mysql:
        yield mysql


@pytest.fixture(scope="session", params=["postgres", "mysql"])
def backend(request: pytest.FixtureRequest) -> str:
    """Every test that goes through ``dsn``/``mutex_factory`` runs once per backend."""
    return request.param


@pytest.fixture(scope="session")
def dsn(
    backend: str,
    postgres_container: PostgresContainer,
    mysql_container: MySqlContainer,
) -> str:
    if backend == "postgres":
        return postgres_container.get_connection_url()
    # testcontainers' get_connection_url() returns a SQLAlchemy-style URL
    # (mysql+pymysql://...); db_mutex's own DSN parser expects a plain
    # mysql:// scheme, so strip the driver suffix.
    _, rest = mysql_container.get_connection_url().split("://", 1)
    return f"mysql://{rest}"


def make_mutex(dsn: str, lock_name: str, backend: str, **kwargs: object) -> Mutex:
    """Build a Mutex with fast intervals so crash-recovery tests don't take minutes."""
    defaults: dict[str, object] = dict(
        heartbeat_interval=0.2,
        alert_threshold=0.6,
        stale_threshold=1.2,
        poll_interval=0.05,
    )
    defaults.update(kwargs)
    m = Mutex(dsn, lock_name, backend=backend, **defaults)  # type: ignore[arg-type]
    m.create_schema()
    return m


@pytest.fixture
def mutex_factory(dsn: str, backend: str):
    created: list[Mutex] = []

    def _factory(lock_name: str = "test-lock", **kwargs: object) -> Mutex:
        m = make_mutex(dsn, lock_name, backend, **kwargs)
        created.append(m)
        return m

    yield _factory

    for m in created:
        with contextlib.suppress(Exception):
            m.close()
