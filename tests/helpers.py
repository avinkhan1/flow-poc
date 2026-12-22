from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from psycopg import sql

from flow_poc import catalog
from flow_poc.db import TenantDb
from flow_poc.models import Classification, Exposure, Label, Status, WorkClass, WorkMessage


def add_file(
    db: TenantDb,
    external_id: str,
    text: str = "quarterly roadmap",
    work_class: WorkClass = WorkClass.FRESH,
) -> UUID:
    """Register a file and return the id of the work item it created."""
    with db.transaction() as conn:
        registered = catalog.register_file(
            conn,
            external_id=external_id,
            name=f"{external_id}.txt",
            version=1,
            exposure=Exposure.INTERNAL,
            text=text,
            work_class=work_class,
        )
        row = conn.execute(
            "SELECT work_item_id FROM work_items WHERE file_id = %s", (registered.file_id,)
        ).fetchone()
    assert row is not None
    work_item_id: UUID = row["work_item_id"]
    return work_item_id


def work_row(db: TenantDb, work_item_id: UUID) -> dict[str, Any]:
    with db.transaction() as conn:
        row = conn.execute(
            """
            SELECT status, attempts, lease_until, not_before, last_error,
                   extract(epoch FROM not_before - now()) AS wait_seconds
              FROM work_items
             WHERE work_item_id = %s
            """,
            (work_item_id,),
        ).fetchone()
    assert row is not None
    return row


def set_work_row(db: TenantDb, work_item_id: UUID, **columns: Any) -> None:
    assignments = sql.SQL(", ").join(
        sql.SQL("{} = {}").format(sql.Identifier(name), sql.Placeholder(name)) for name in columns
    )
    with db.transaction() as conn:
        conn.execute(
            sql.SQL("UPDATE work_items SET {} WHERE work_item_id = {}").format(
                assignments, sql.Placeholder("work_item_id")
            ),
            {**columns, "work_item_id": work_item_id},
        )


def queue_item(db: TenantDb, work_item_id: UUID, attempts: int = 0) -> WorkMessage:
    """Put a row in the state the Dispatcher leaves it in, and return its message."""
    set_work_row(
        db,
        work_item_id,
        status=Status.QUEUED,
        attempts=attempts,
        lease_until=datetime.now(UTC) + timedelta(minutes=15),
    )
    return WorkMessage(db.tenant_id, work_item_id)


def file_labels(db: TenantDb) -> dict[str, str | None]:
    with db.transaction() as conn:
        rows = conn.execute("SELECT external_id, label FROM files").fetchall()
    return {row["external_id"]: row["label"] for row in rows}


class CountingClassifier:
    def __init__(self, error: Exception | None = None) -> None:
        self.calls = 0
        self._error = error

    def classify(self, text: str) -> Classification:
        self.calls += 1
        if self._error is not None:
            raise self._error
        return Classification(Label.INTERNAL, "test label")
