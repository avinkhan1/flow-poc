from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from threading import Barrier
from uuid import UUID

import pytest

from flow_poc import work
from flow_poc.db import TenantDb
from flow_poc.models import ClaimedItem, Classification, Label, Status
from flow_poc.policy import MAX_ATTEMPTS, RETRY_WAITS_SECONDS
from tests.conftest import MakeTenant
from tests.helpers import add_file, queue_item, set_work_row, work_row

RESULT = Classification(Label.INTERNAL, "test label")


def claim(db: TenantDb, work_item_id: UUID) -> ClaimedItem | None:
    with db.transaction() as conn:
        return work.claim(conn, work_item_id)


def test_a_queued_row_is_claimed_once(make_tenant: MakeTenant) -> None:
    db = make_tenant("a")
    message = queue_item(db, add_file(db, "f1"))

    first = claim(db, message.work_item_id)
    second = claim(db, message.work_item_id)

    assert first is not None and first.attempt == 1
    assert second is None
    assert work_row(db, message.work_item_id)["status"] == Status.RUNNING


def test_only_one_of_many_concurrent_deliveries_wins(make_tenant: MakeTenant) -> None:
    db = make_tenant("a")
    message = queue_item(db, add_file(db, "f1"))
    deliveries = 8
    barrier = Barrier(deliveries)

    def deliver() -> ClaimedItem | None:
        barrier.wait()
        return claim(db, message.work_item_id)

    with ThreadPoolExecutor(deliveries) as pool:
        results = list(pool.map(lambda _: deliver(), range(deliveries)))

    assert sum(result is not None for result in results) == 1
    assert work_row(db, message.work_item_id)["attempts"] == 1


def test_a_waiting_row_cannot_be_claimed(make_tenant: MakeTenant) -> None:
    db = make_tenant("a")

    assert claim(db, add_file(db, "f1")) is None


def test_a_running_row_is_taken_over_only_after_its_lease_passes(
    make_tenant: MakeTenant,
) -> None:
    db = make_tenant("a")
    message = queue_item(db, add_file(db, "f1"))
    assert claim(db, message.work_item_id) is not None
    assert claim(db, message.work_item_id) is None

    set_work_row(db, message.work_item_id, lease_until=datetime.now(UTC) - timedelta(seconds=1))
    takeover = claim(db, message.work_item_id)

    assert takeover is not None and takeover.attempt == 2


def test_a_message_naming_the_wrong_tenant_claims_nothing(make_tenant: MakeTenant) -> None:
    a, b = make_tenant("a"), make_tenant("b")
    message = queue_item(a, add_file(a, "f1"))

    assert claim(b, message.work_item_id) is None
    assert work_row(a, message.work_item_id)["status"] == Status.QUEUED


@pytest.mark.parametrize(
    ("attempt", "expected_wait"), list(enumerate(RETRY_WAITS_SECONDS, start=1))
)
def test_a_failed_attempt_waits_ten_times_longer_each_time(
    make_tenant: MakeTenant, attempt: int, expected_wait: int
) -> None:
    db = make_tenant("a")
    message = queue_item(db, add_file(db, "f1"), attempts=attempt - 1)
    item = claim(db, message.work_item_id)
    assert item is not None

    with db.transaction() as conn:
        status = work.retry_later(conn, item, "TimeoutError: provider timed out")

    row = work_row(db, message.work_item_id)
    assert status == row["status"] == Status.WAITING
    assert row["attempts"] == attempt
    assert row["lease_until"] is None
    assert row["last_error"] == "TimeoutError: provider timed out"
    assert expected_wait - 5 < row["wait_seconds"] <= expected_wait


def test_the_last_failed_attempt_quarantines_the_row(make_tenant: MakeTenant) -> None:
    db = make_tenant("a")
    message = queue_item(db, add_file(db, "f1"), attempts=MAX_ATTEMPTS - 1)
    item = claim(db, message.work_item_id)
    assert item is not None

    with db.transaction() as conn:
        status = work.retry_later(conn, item, "TimeoutError: provider timed out")

    row = work_row(db, message.work_item_id)
    assert status == row["status"] == Status.QUARANTINED
    assert row["not_before"] is None


def test_a_rate_limit_does_not_count_as_an_attempt(make_tenant: MakeTenant) -> None:
    db = make_tenant("a")
    message = queue_item(db, add_file(db, "f1"))
    item = claim(db, message.work_item_id)
    assert item is not None

    with db.transaction() as conn:
        assert work.defer(conn, item, timedelta(seconds=30))

    row = work_row(db, message.work_item_id)
    assert (row["status"], row["attempts"]) == (Status.WAITING, 0)
    assert 25 < row["wait_seconds"] <= 30


def test_a_worker_that_lost_its_claim_writes_nothing(make_tenant: MakeTenant) -> None:
    db = make_tenant("a")
    message = queue_item(db, add_file(db, "f1"))
    slow = claim(db, message.work_item_id)
    assert slow is not None
    set_work_row(db, message.work_item_id, lease_until=datetime.now(UTC) - timedelta(seconds=1))
    assert claim(db, message.work_item_id) is not None

    with db.transaction() as conn:
        saved = work.complete(conn, slow, RESULT, "v1", "stub")
        stored = work.find_classification(conn, slow.content_hash, "v1", "stub")

    assert saved is False
    assert stored is None
    assert work_row(db, message.work_item_id)["status"] == Status.RUNNING
