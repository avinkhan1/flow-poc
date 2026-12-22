import psycopg
import pytest
from psycopg import sql

from flow_poc import provision
from flow_poc.db import Pool, TenantDb, open_pool
from tests.conftest import APP_URL, MakeTenant
from tests.helpers import add_file

TENANT_TABLES = {"tenants", "files", "file_texts", "classifications", "work_items"}


def count_files(conn: psycopg.Connection[dict[str, object]]) -> object:
    row = conn.execute("SELECT count(*) AS n FROM files").fetchone()
    assert row is not None
    return row["n"]


def test_without_a_tenant_no_row_is_visible(make_tenant: MakeTenant, app_pool: Pool) -> None:
    add_file(make_tenant("a"), "a1")

    with app_pool.connection() as conn:
        assert count_files(conn) == 0
        assert conn.execute("UPDATE files SET label = 'public'").rowcount == 0


def test_a_tenant_reaches_only_its_own_rows(make_tenant: MakeTenant) -> None:
    a, b = make_tenant("a"), make_tenant("b")
    add_file(a, "a1")
    add_file(a, "a2")
    add_file(b, "b1")

    with a.transaction() as conn:
        assert count_files(conn) == 2
        changed = conn.execute(
            "UPDATE files SET label = 'public' WHERE tenant_id = %s", (b.tenant_id,)
        ).rowcount
        assert changed == 0


def test_a_row_cannot_be_written_for_another_tenant(make_tenant: MakeTenant) -> None:
    a, b = make_tenant("a"), make_tenant("b")

    with pytest.raises(psycopg.errors.InsufficientPrivilege), a.transaction() as conn:
        conn.execute(
            """
            INSERT INTO files (tenant_id, external_id, name, version, content_hash, exposure)
            VALUES (%s, 'x', 'x', 1, 'h', 'private')
            """,
            (b.tenant_id,),
        )


def test_the_setting_does_not_travel_with_the_pooled_connection(
    make_tenant: MakeTenant,
) -> None:
    tenant = make_tenant("a")
    add_file(tenant, "a1")
    single = open_pool(APP_URL, max_size=1)
    try:
        with TenantDb(single, tenant.tenant_id).transaction() as conn:
            assert count_files(conn) == 1
        with single.connection() as conn:
            assert count_files(conn) == 0
    finally:
        single.close()


def test_partitions_are_not_reachable_directly(make_tenant: MakeTenant) -> None:
    tenant = make_tenant("a")
    partition = sql.Identifier(f"files_{tenant.tenant_id.hex}")

    with pytest.raises(psycopg.errors.InsufficientPrivilege), tenant.transaction() as conn:
        conn.execute(sql.SQL("SELECT 1 FROM {}").format(partition))


def test_the_service_login_cannot_skip_the_policies(app_pool: Pool) -> None:
    with app_pool.connection() as conn:
        row = conn.execute(
            "SELECT rolsuper, rolbypassrls FROM pg_roles WHERE rolname = current_user"
        ).fetchone()
    assert row == {"rolsuper": False, "rolbypassrls": False}


def test_every_table_with_a_tenant_id_is_guarded(owner: provision.OwnerConn) -> None:
    rows = owner.execute(
        """
        SELECT c.relname,
               c.relrowsecurity AND c.relforcerowsecurity
                   AND EXISTS (SELECT 1 FROM pg_policy p WHERE p.polrelid = c.oid) AS guarded
          FROM pg_class c
          JOIN pg_namespace n ON n.oid = c.relnamespace
          JOIN pg_attribute a ON a.attrelid = c.oid AND a.attname = 'tenant_id'
         WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p') AND NOT c.relispartition
        """
    ).fetchall()
    guarded = {name for name, is_guarded in rows if is_guarded}
    unguarded = {name for name, is_guarded in rows if not is_guarded}

    assert unguarded == set()
    assert guarded == TENANT_TABLES
