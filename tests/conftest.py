import os
from collections.abc import Callable, Iterator

import psycopg
import pytest

from flow_poc import provision
from flow_poc.db import Pool, TenantDb, open_pool

HOST = os.environ.get("FLOW_TEST_DATABASE_HOST", "127.0.0.1:5436")
OWNER_URL = f"postgresql://flow_owner:owner_dev@{HOST}/flow_test"
APP_URL = f"postgresql://flow_app:app_dev@{HOST}/flow_test"
DISPATCHER_URL = f"postgresql://flow_dispatcher:dispatcher_dev@{HOST}/flow_test"

type MakeTenant = Callable[..., TenantDb]


@pytest.fixture
def owner() -> Iterator[provision.OwnerConn]:
    """A fresh schema for every test, on the migration login."""
    with psycopg.connect(OWNER_URL, autocommit=True) as conn:
        conn.execute("DROP SCHEMA public CASCADE")
        conn.execute("CREATE SCHEMA public")
        provision.apply_schema(conn)
        yield conn


@pytest.fixture
def app_pool(owner: provision.OwnerConn) -> Iterator[Pool]:
    pool = open_pool(APP_URL, max_size=10)
    yield pool
    pool.close()


@pytest.fixture
def dispatcher_pool(owner: provision.OwnerConn) -> Iterator[Pool]:
    pool = open_pool(DISPATCHER_URL, max_size=2)
    yield pool
    pool.close()


@pytest.fixture
def make_tenant(owner: provision.OwnerConn, app_pool: Pool) -> MakeTenant:
    def make(name: str, weight: int = 1) -> TenantDb:
        return TenantDb(app_pool, provision.create_tenant(owner, name, weight))

    return make
