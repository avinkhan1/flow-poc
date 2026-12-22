from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from psycopg import Connection
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

type Conn = Connection[dict[str, Any]]
type Pool = ConnectionPool[Conn]


def open_pool(conninfo: str, *, max_size: int = 5) -> Pool:
    return ConnectionPool(
        conninfo,
        connection_class=Connection[dict[str, Any]],
        kwargs={"row_factory": dict_row},
        min_size=1,
        max_size=max_size,
        open=True,
    )


@dataclass(frozen=True)
class TenantDb:
    """The only way service code reaches tenant tables: a pool bound to one verified tenant."""

    pool: Pool
    tenant_id: UUID

    @contextmanager
    def transaction(self) -> Iterator[Conn]:
        """One transaction that can see this tenant's rows and no others.

        The setting is local to the transaction, so the pooled connection does not carry
        it to whoever borrows it next. With no setting, the row-level security policies
        match no row at all.
        """
        with self.pool.connection() as conn:
            conn.execute("SELECT set_config('app.tenant_id', %s, true)", (str(self.tenant_id),))
            yield conn
