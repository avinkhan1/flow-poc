from collections import Counter
from datetime import UTC, datetime, timedelta
from uuid import UUID

import psycopg
import pytest

from flow_poc import provision
from flow_poc.db import Pool, TenantDb
from flow_poc.dispatcher import Dispatcher, Group, allowances
from flow_poc.models import Status, WorkClass
from flow_poc.policy import MAX_ATTEMPTS
from flow_poc.queue import InMemoryQueue
from tests.conftest import MakeTenant
from tests.helpers import add_file, set_work_row, work_row

A, B, C = (UUID(int=n) for n in (1, 2, 3))
LONG_AGO = timedelta(hours=1)


def statuses(db: TenantDb) -> Counter[str]:
    with db.transaction() as conn:
        rows = conn.execute("SELECT status FROM work_items").fetchall()
    return Counter(row["status"] for row in rows)


@pytest.mark.parametrize(
    ("groups", "capacity", "expected"),
    [
        pytest.param(
            [
                Group(A, WorkClass.BACKLOG, weight=3, has_ready=True, in_flight=0),
                Group(B, WorkClass.FRESH, weight=3, has_ready=True, in_flight=0),
                Group(C, WorkClass.FRESH, weight=3, has_ready=False, in_flight=0),
            ],
            2_000_000,
            {(A, WorkClass.BACKLOG): 1_000_000, (B, WorkClass.FRESH): 1_000_000},
            id="equal weights split evenly and an idle tenant is not counted",
        ),
        pytest.param(
            [Group(A, WorkClass.BACKLOG, weight=1, has_ready=True, in_flight=0)],
            60,
            {(A, WorkClass.BACKLOG): 60},
            id="a tenant alone gets everything",
        ),
        pytest.param(
            [
                Group(A, WorkClass.BACKLOG, weight=1, has_ready=False, in_flight=4),
                Group(B, WorkClass.FRESH, weight=3, has_ready=True, in_flight=0),
            ],
            8,
            {(A, WorkClass.BACKLOG): 2, (B, WorkClass.FRESH): 6},
            id="work in flight keeps its group in the sum",
        ),
        pytest.param(
            [
                Group(A, WorkClass.BACKLOG, weight=1, has_ready=True, in_flight=0),
                Group(B, WorkClass.FRESH, weight=30, has_ready=True, in_flight=0),
            ],
            10,
            {(A, WorkClass.BACKLOG): 1, (B, WorkClass.FRESH): 9},
            id="the smallest share is never zero",
        ),
        pytest.param([], 60, {}, id="nothing to do"),
    ],
)
def test_allowances(
    groups: list[Group], capacity: int, expected: dict[tuple[UUID, WorkClass], int]
) -> None:
    assert allowances(groups, capacity) == expected


def test_a_round_releases_each_tenants_share_and_publishes_it(
    make_tenant: MakeTenant, dispatcher_pool: Pool
) -> None:
    big, small = make_tenant("big", weight=3), make_tenant("small", weight=1)
    for n in range(10):
        add_file(big, f"big-{n}", text=f"big {n}", work_class=WorkClass.BACKLOG)
        add_file(small, f"small-{n}", text=f"small {n}", work_class=WorkClass.FRESH)
    queue = InMemoryQueue()

    released = Dispatcher(dispatcher_pool, queue, capacity=6).run_round()

    assert released == len(queue) == 6
    assert statuses(big) == {Status.QUEUED: 3, Status.WAITING: 7}
    assert statuses(small) == {Status.QUEUED: 3, Status.WAITING: 7}


def test_a_round_only_tops_up_what_has_finished(
    make_tenant: MakeTenant, dispatcher_pool: Pool
) -> None:
    db = make_tenant("a")
    items = [add_file(db, f"f{n}", text=f"text {n}") for n in range(5)]
    dispatcher = Dispatcher(dispatcher_pool, InMemoryQueue(), capacity=2)

    assert dispatcher.run_round() == 2
    assert dispatcher.run_round() == 0

    set_work_row(db, items[0], status=Status.DONE, lease_until=None)
    assert dispatcher.run_round() == 1
    assert [work_row(db, item)["status"] for item in items[:4]] == [
        Status.DONE,
        Status.QUEUED,
        Status.QUEUED,
        Status.WAITING,
    ]


def test_work_that_is_not_due_or_belongs_to_a_paused_tenant_stays(
    make_tenant: MakeTenant, dispatcher_pool: Pool, owner: provision.OwnerConn
) -> None:
    backing_off, paused = make_tenant("backing-off"), make_tenant("paused")
    not_due = add_file(backing_off, "retrying", text="1")
    due = add_file(backing_off, "new", text="2")
    set_work_row(backing_off, not_due, not_before=datetime.now(UTC) + timedelta(minutes=5))
    add_file(paused, "f1")
    owner.execute("UPDATE tenants SET paused = true WHERE tenant_id = %s", (paused.tenant_id,))

    assert Dispatcher(dispatcher_pool, InMemoryQueue(), capacity=10).run_round() == 1
    assert work_row(backing_off, not_due)["status"] == Status.WAITING
    assert work_row(backing_off, due)["status"] == Status.QUEUED
    assert statuses(paused) == {Status.WAITING: 1}


def test_the_sweeper_recovers_rows_whose_lease_has_passed(
    make_tenant: MakeTenant, dispatcher_pool: Pool
) -> None:
    db = make_tenant("a")
    expired = datetime.now(UTC) - LONG_AGO
    lost_message = add_file(db, "lost-message", text="1")
    dead_worker = add_file(db, "dead-worker", text="2")
    always_dies = add_file(db, "always-dies", text="3")
    still_working = add_file(db, "still-working", text="4")
    set_work_row(db, lost_message, status=Status.QUEUED, lease_until=expired)
    set_work_row(db, dead_worker, status=Status.RUNNING, attempts=1, lease_until=expired)
    set_work_row(db, always_dies, status=Status.RUNNING, attempts=MAX_ATTEMPTS, lease_until=expired)
    set_work_row(
        db,
        still_working,
        status=Status.RUNNING,
        attempts=1,
        lease_until=datetime.now(UTC) + timedelta(minutes=5),
    )

    swept = Dispatcher(dispatcher_pool, InMemoryQueue(), capacity=10).sweep()

    assert swept == {Status.WAITING: 2, Status.QUARANTINED: 1}
    assert [
        work_row(db, item)["status"]
        for item in (lost_message, dead_worker, always_dies, still_working)
    ] == [Status.WAITING, Status.WAITING, Status.QUARANTINED, Status.RUNNING]


@pytest.mark.parametrize(
    "statement",
    [
        "SELECT 1 FROM files",
        "SELECT 1 FROM classifications",
        "UPDATE work_items SET attempts = 0",
        "DELETE FROM work_items",
    ],
)
def test_the_dispatcher_login_can_only_move_work_between_states(
    dispatcher_pool: Pool, statement: str
) -> None:
    with (
        pytest.raises(psycopg.errors.InsufficientPrivilege),
        dispatcher_pool.connection() as conn,
    ):
        conn.execute(statement)
