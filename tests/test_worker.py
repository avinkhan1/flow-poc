from datetime import timedelta

import pytest

from flow_poc.classifier import (
    Classifier,
    KeywordClassifier,
    PermanentError,
    RateLimitedError,
    TransientError,
)
from flow_poc.db import Pool
from flow_poc.models import Label, Status
from flow_poc.worker import Worker
from tests.conftest import MakeTenant
from tests.helpers import CountingClassifier, add_file, file_labels, queue_item, work_row


def worker_with(pool: Pool, classifier: Classifier) -> Worker:
    return Worker(pool, classifier, prompt_version="v1", model="stub")


def test_a_file_is_labelled_and_its_row_marked_done(
    make_tenant: MakeTenant, app_pool: Pool
) -> None:
    db = make_tenant("a")
    message = queue_item(db, add_file(db, "f1", text="salary review 2026"))

    worker_with(app_pool, KeywordClassifier()).handle(message)

    row = work_row(db, message.work_item_id)
    assert (row["status"], row["attempts"], row["lease_until"]) == (Status.DONE, 1, None)
    assert file_labels(db) == {"f1": Label.CONFIDENTIAL}


def test_a_second_delivery_of_finished_work_does_nothing(
    make_tenant: MakeTenant, app_pool: Pool
) -> None:
    db = make_tenant("a")
    message = queue_item(db, add_file(db, "f1"))
    classifier = CountingClassifier()
    worker = worker_with(app_pool, classifier)

    worker.handle(message)
    worker.handle(message)

    assert classifier.calls == 1
    assert work_row(db, message.work_item_id)["attempts"] == 1


def test_copies_of_one_file_share_one_classification(
    make_tenant: MakeTenant, app_pool: Pool
) -> None:
    db = make_tenant("a")
    classifier = CountingClassifier()
    worker = worker_with(app_pool, classifier)

    for external_id in ("copy-1", "copy-2", "copy-3"):
        worker.handle(queue_item(db, add_file(db, external_id, text="same words")))

    assert classifier.calls == 1
    assert file_labels(db) == dict.fromkeys(("copy-1", "copy-2", "copy-3"), Label.INTERNAL)


def test_a_classification_is_never_shared_between_tenants(
    make_tenant: MakeTenant, app_pool: Pool
) -> None:
    a, b = make_tenant("a"), make_tenant("b")
    classifier = CountingClassifier()
    worker = worker_with(app_pool, classifier)

    worker.handle(queue_item(a, add_file(a, "f1", text="same words")))
    worker.handle(queue_item(b, add_file(b, "f1", text="same words")))

    assert classifier.calls == 2


@pytest.mark.parametrize(
    ("error", "status", "attempts"),
    [
        (TransientError("provider timed out"), Status.WAITING, 1),
        (RuntimeError("unexpected"), Status.WAITING, 1),
        (PermanentError("file is encrypted"), Status.FAILED, 1),
        (RateLimitedError(timedelta(seconds=30)), Status.WAITING, 0),
    ],
)
def test_each_kind_of_failure_leaves_the_row_in_the_right_state(
    make_tenant: MakeTenant, app_pool: Pool, error: Exception, status: Status, attempts: int
) -> None:
    db = make_tenant("a")
    message = queue_item(db, add_file(db, "f1"))

    worker_with(app_pool, CountingClassifier(error)).handle(message)

    row = work_row(db, message.work_item_id)
    assert (row["status"], row["attempts"], row["lease_until"]) == (status, attempts, None)
    assert file_labels(db) == {"f1": None}
