"""Decides whose work is released next. Keeps nothing in memory between rounds."""

import logging
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from uuid import UUID

from flow_poc.db import Conn, Pool
from flow_poc.models import Status, Step, WorkClass, WorkMessage
from flow_poc.policy import CLASS_WEIGHTS, MAX_ATTEMPTS, QUEUED_LEASE, SWEEP_GRACE
from flow_poc.queue import Publisher

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Group:
    """One tenant's work of one class, for one step."""

    tenant_id: UUID
    work_class: WorkClass
    weight: int
    has_ready: bool
    in_flight: int


def allowances(groups: Sequence[Group], capacity: int) -> dict[tuple[UUID, WorkClass], int]:
    """Divide the capacity among the groups with unfinished work, by weight.

    A group with nothing waiting and nothing in flight is left out of the sum, so
    nothing is reserved for an idle tenant. No group gets less than one.
    """
    active = [g for g in groups if g.has_ready or g.in_flight]
    total = sum(g.weight for g in active)
    return {(g.tenant_id, g.work_class): max(1, capacity * g.weight // total) for g in active}


class Dispatcher:
    def __init__(self, pool: Pool, publisher: Publisher, *, capacity: int) -> None:
        self._pool = pool
        self._publisher = publisher
        self._capacity = capacity

    def run_round(self, step: Step = Step.CLASSIFY) -> int:
        """Top each group up to its allowance, commit, then publish the pointers."""
        released: list[WorkMessage] = []
        with self._pool.connection() as conn:
            groups = _load_groups(conn, step)
            shares = allowances(groups, self._capacity)
            for group in groups:
                room = shares.get((group.tenant_id, group.work_class), 0) - group.in_flight
                if group.has_ready and room > 0:
                    released += _release(conn, step, group, room)

        for message in released:
            self._publisher.publish(message)
        return len(released)

    def sweep(self) -> Counter[Status]:
        """Recover rows whose lease has passed: a lost message or a dead worker."""
        with self._pool.connection() as conn:
            rows = conn.execute(
                """
                UPDATE work_items
                   SET status = CASE WHEN status = 'running' AND attempts >= %(max)s
                                     THEN 'quarantined' ELSE 'waiting' END,
                       lease_until = NULL
                 WHERE status IN ('queued', 'running')
                   AND lease_until < now() - %(grace)s
             RETURNING status
                """,
                {"max": MAX_ATTEMPTS, "grace": SWEEP_GRACE},
            ).fetchall()
        swept = Counter(Status(row["status"]) for row in rows)
        if swept:
            logger.warning("swept expired leases: %s", dict(swept))
        return swept


def _load_groups(conn: Conn, step: Step) -> list[Group]:
    rows = conn.execute(
        """
        SELECT t.tenant_id, t.weight, c.class,
               EXISTS (SELECT 1 FROM work_items w
                        WHERE w.tenant_id = t.tenant_id AND w.step = %(step)s
                          AND w.class = c.class AND w.status = 'waiting'
                          AND (w.not_before IS NULL OR w.not_before <= now())) AS has_ready,
               (SELECT count(*) FROM work_items w
                 WHERE w.tenant_id = t.tenant_id AND w.step = %(step)s
                   AND w.class = c.class AND w.status IN ('queued', 'running')) AS in_flight
          FROM tenants t
         CROSS JOIN unnest(%(classes)s::text[]) AS c(class)
         WHERE NOT t.paused
         ORDER BY t.tenant_id, c.class
        """,
        {"step": step, "classes": list(WorkClass)},
    ).fetchall()
    return [
        Group(
            tenant_id=row["tenant_id"],
            work_class=WorkClass(row["class"]),
            weight=row["weight"] * CLASS_WEIGHTS[WorkClass(row["class"])],
            has_ready=row["has_ready"],
            in_flight=row["in_flight"],
        )
        for row in rows
    ]


def _release(conn: Conn, step: Step, group: Group, limit: int) -> list[WorkMessage]:
    rows = conn.execute(
        """
        UPDATE work_items
           SET status = 'queued', lease_until = now() + %(lease)s
         WHERE tenant_id = %(tenant_id)s
           AND work_item_id IN (
               SELECT work_item_id
                 FROM work_items
                WHERE tenant_id = %(tenant_id)s AND step = %(step)s AND class = %(class)s
                  AND status = 'waiting'
                  AND (not_before IS NULL OR not_before <= now())
                ORDER BY created_at
                LIMIT %(limit)s
                  FOR UPDATE SKIP LOCKED)
     RETURNING work_item_id
        """,
        {
            "tenant_id": group.tenant_id,
            "step": step,
            "class": group.work_class,
            "lease": QUEUED_LEASE,
            "limit": limit,
        },
    ).fetchall()
    return [WorkMessage(group.tenant_id, row["work_item_id"]) for row in rows]
