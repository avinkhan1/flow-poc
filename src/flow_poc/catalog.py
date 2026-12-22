"""What the API reads and writes for one tenant. Every function runs inside a tenant transaction."""

import hashlib
from dataclasses import dataclass
from datetime import timedelta
from typing import Any
from uuid import UUID

from psycopg import sql

from flow_poc.db import Conn
from flow_poc.models import Exposure, Status, Step, WorkClass

SORT_COLUMNS = {"created_at": "created_at", "attempts": "attempts"}


@dataclass(frozen=True)
class Registered:
    file_id: UUID
    version: int
    work_item_created: bool


def content_hash_of(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def register_file(
    conn: Conn,
    *,
    external_id: str,
    name: str,
    version: int,
    exposure: Exposure,
    text: str,
    work_class: WorkClass,
) -> Registered:
    """Record a file version and the work it needs. Safe to call again with the same version."""
    content_hash = content_hash_of(text)
    conn.execute(
        """
        INSERT INTO files (external_id, name, version, content_hash, exposure)
        VALUES (%(external_id)s, %(name)s, %(version)s, %(content_hash)s, %(exposure)s)
        ON CONFLICT (tenant_id, external_id) DO UPDATE
           SET name = EXCLUDED.name, version = EXCLUDED.version, exposure = EXCLUDED.exposure,
               content_hash = EXCLUDED.content_hash, modified_at = now(),
               label = CASE WHEN files.content_hash = EXCLUDED.content_hash THEN files.label END
         WHERE files.version < EXCLUDED.version
        """,
        {
            "external_id": external_id,
            "name": name,
            "version": version,
            "content_hash": content_hash,
            "exposure": exposure,
        },
    )
    current = conn.execute(
        "SELECT file_id, version FROM files WHERE external_id = %s", (external_id,)
    ).fetchone()
    if current is None:
        raise LookupError(f"file {external_id} vanished after upsert")
    if current["version"] != version:
        return Registered(current["file_id"], current["version"], work_item_created=False)

    conn.execute(
        "INSERT INTO file_texts (content_hash, body) VALUES (%s, %s) ON CONFLICT DO NOTHING",
        (content_hash, text),
    )
    created = conn.execute(
        """
        INSERT INTO work_items (file_id, file_version, step, class)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (tenant_id, file_id, file_version, step) DO NOTHING
        """,
        (current["file_id"], version, Step.CLASSIFY, work_class),
    ).rowcount
    return Registered(current["file_id"], version, work_item_created=bool(created))


def list_files(
    conn: Conn, *, limit: int, after: UUID | None, exposure: Exposure | None
) -> list[dict[str, Any]]:
    return conn.execute(
        """
        SELECT file_id, external_id, name, version, exposure, label, modified_at
          FROM files
         WHERE deleted_at IS NULL
           AND (%(after)s::uuid IS NULL OR file_id > %(after)s)
           AND (%(exposure)s::text IS NULL OR exposure = %(exposure)s)
         ORDER BY file_id
         LIMIT %(limit)s
        """,
        {"after": after, "exposure": exposure, "limit": limit},
    ).fetchall()


def work_summary(conn: Conn, step: Step = Step.CLASSIFY) -> dict[Status, int]:
    rows = conn.execute(
        "SELECT status, count(*) AS n FROM work_items WHERE step = %s GROUP BY status", (step,)
    ).fetchall()
    counts = {Status(row["status"]): row["n"] for row in rows}
    return {status: counts.get(status, 0) for status in Status}


def list_quarantined(
    conn: Conn, *, limit: int, offset: int, sort: str, error_contains: str | None
) -> list[dict[str, Any]]:
    """Quarantined work with the file it belongs to, for the review screen."""
    query = sql.SQL(
        """
        SELECT w.work_item_id, w.file_id, f.name AS file_name,
               w.attempts, w.last_error, w.created_at
          FROM work_items w
          JOIN files f USING (tenant_id, file_id)
         WHERE w.status = 'quarantined'
           AND (%(pattern)s::text IS NULL OR w.last_error LIKE %(pattern)s)
         ORDER BY w.{order}, w.work_item_id
         LIMIT %(limit)s OFFSET %(offset)s
        """
    ).format(order=sql.Identifier(SORT_COLUMNS[sort]))
    pattern = like_pattern(error_contains) if error_contains else None
    return conn.execute(query, {"pattern": pattern, "limit": limit, "offset": offset}).fetchall()


def like_pattern(text: str) -> str:
    """A LIKE pattern that finds the text literally, with its own % and _ escaped."""
    escaped = text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return f"%{escaped}%"


def replay(conn: Conn, *, include_failed: bool = False, delay_seconds: int = 0) -> int:
    """Put quarantined work back in line with a fresh set of attempts.

    It takes its turn through the Dispatcher. The delay is counted on the database's
    clock, like every other time on a work row.
    """
    statuses = [Status.QUARANTINED, Status.FAILED] if include_failed else [Status.QUARANTINED]
    return conn.execute(
        """
        UPDATE work_items
           SET status = 'waiting', attempts = 0, last_error = NULL, lease_until = NULL,
               not_before = CASE WHEN %(delay)s > interval '0' THEN now() + %(delay)s END
         WHERE status = ANY(%(statuses)s)
        """,
        {"delay": timedelta(seconds=delay_seconds), "statuses": statuses},
    ).rowcount
