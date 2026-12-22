"""Every change a worker makes to a work row. Each one is a single conditional update."""

from datetime import timedelta
from uuid import UUID

from flow_poc.db import Conn
from flow_poc.models import ClaimedItem, Classification, Label, Status
from flow_poc.policy import MAX_ATTEMPTS, RETRY_WAITS_SECONDS, RUNNING_LEASE


def claim(conn: Conn, work_item_id: UUID) -> ClaimedItem | None:
    row = conn.execute(
        """
        WITH claimed AS (
            UPDATE work_items
               SET status = 'running', attempts = attempts + 1,
                   lease_until = now() + %(lease)s
             WHERE work_item_id = %(id)s
               AND (status = 'queued' OR (status = 'running' AND lease_until < now()))
         RETURNING tenant_id, work_item_id, file_id, attempts
        )
        SELECT c.work_item_id, c.file_id, c.attempts, f.content_hash
          FROM claimed c
          JOIN files f USING (tenant_id, file_id)
        """,
        {"id": work_item_id, "lease": RUNNING_LEASE},
    ).fetchone()
    if row is None:
        return None
    return ClaimedItem(row["work_item_id"], row["file_id"], row["content_hash"], row["attempts"])


def find_classification(
    conn: Conn, content_hash: str, prompt_version: str, model: str
) -> Classification | None:
    row = conn.execute(
        """
        SELECT label, reason
          FROM classifications
         WHERE content_hash = %s AND prompt_version = %s AND model = %s
        """,
        (content_hash, prompt_version, model),
    ).fetchone()
    return Classification(Label(row["label"]), row["reason"]) if row else None


def load_text(conn: Conn, content_hash: str) -> str:
    row = conn.execute(
        "SELECT body FROM file_texts WHERE content_hash = %s", (content_hash,)
    ).fetchone()
    if row is None:
        raise LookupError(f"no extracted text for content hash {content_hash}")
    return str(row["body"])


def complete(
    conn: Conn, item: ClaimedItem, result: Classification, prompt_version: str, model: str
) -> bool:
    """Save the label and mark the row done in the caller's transaction.

    Returns False, having written nothing, if this worker no longer holds the claim.
    """
    still_ours = conn.execute(
        """
        UPDATE work_items
           SET status = 'done', lease_until = NULL, last_error = NULL
         WHERE work_item_id = %s AND status = 'running' AND attempts = %s
        """,
        (item.work_item_id, item.attempt),
    ).rowcount
    if not still_ours:
        return False

    conn.execute(
        """
        INSERT INTO classifications (content_hash, prompt_version, model, label, reason)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT DO NOTHING
        """,
        (item.content_hash, prompt_version, model, result.label, result.reason),
    )
    stored = find_classification(conn, item.content_hash, prompt_version, model)
    if stored is None:
        raise LookupError(f"classification for {item.content_hash} vanished after insert")
    conn.execute(
        "UPDATE files SET label = %s WHERE file_id = %s AND content_hash = %s",
        (stored.label, item.file_id, item.content_hash),
    )
    return True


def fail(conn: Conn, item: ClaimedItem, error: str) -> bool:
    return bool(
        conn.execute(
            """
            UPDATE work_items
               SET status = 'failed', lease_until = NULL, last_error = %s
             WHERE work_item_id = %s AND status = 'running' AND attempts = %s
            """,
            (error, item.work_item_id, item.attempt),
        ).rowcount
    )


def retry_later(conn: Conn, item: ClaimedItem, error: str) -> Status | None:
    """Back to waiting with a growing wait, or quarantined after the last attempt."""
    row = conn.execute(
        """
        UPDATE work_items
           SET status = CASE WHEN attempts >= %(max)s THEN 'quarantined' ELSE 'waiting' END,
               not_before = CASE WHEN attempts >= %(max)s THEN NULL
                                 ELSE now() + (%(waits)s::int[])[attempts] * interval '1 second'
                            END,
               lease_until = NULL, last_error = %(error)s
         WHERE work_item_id = %(id)s AND status = 'running' AND attempts = %(attempt)s
     RETURNING status
        """,
        {
            "max": MAX_ATTEMPTS,
            "waits": list(RETRY_WAITS_SECONDS),
            "error": error,
            "id": item.work_item_id,
            "attempt": item.attempt,
        },
    ).fetchone()
    return Status(row["status"]) if row else None


def defer(conn: Conn, item: ClaimedItem, wait: timedelta) -> bool:
    """Back to waiting without counting the attempt: a rate limit is not a failure."""
    return bool(
        conn.execute(
            """
            UPDATE work_items
               SET status = 'waiting', attempts = attempts - 1,
                   not_before = now() + %s, lease_until = NULL
             WHERE work_item_id = %s AND status = 'running' AND attempts = %s
            """,
            (wait, item.work_item_id, item.attempt),
        ).rowcount
    )
