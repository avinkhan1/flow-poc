import logging

from flow_poc import work
from flow_poc.classifier import Classifier, PermanentError, RateLimitedError
from flow_poc.db import Pool, TenantDb
from flow_poc.models import WorkMessage

logger = logging.getLogger(__name__)

MAX_ERROR_LENGTH = 200


def describe(error: Exception) -> str:
    return f"{type(error).__name__}: {error}"[:MAX_ERROR_LENGTH]


class Worker:
    def __init__(
        self, pool: Pool, classifier: Classifier, *, prompt_version: str, model: str
    ) -> None:
        self._pool = pool
        self._classifier = classifier
        self._prompt_version = prompt_version
        self._model = model

    def handle(self, message: WorkMessage) -> None:
        """Process one delivery. Returning means the message can be acknowledged.

        An exception that escapes means the database could not be reached, so the
        message is left to be delivered again.
        """
        db = TenantDb(self._pool, message.tenant_id)
        log = {"tenant_id": str(message.tenant_id), "work_item_id": str(message.work_item_id)}

        with db.transaction() as conn:
            item = work.claim(conn, message.work_item_id)
            if item is None:
                logger.info("delivery dropped: row is not claimable", extra=log)
                return
            result = work.find_classification(
                conn, item.content_hash, self._prompt_version, self._model
            )
            text = None if result else work.load_text(conn, item.content_hash)

        try:
            if text is not None:
                result = self._classifier.classify(text)
        except RateLimitedError as error:
            with db.transaction() as conn:
                work.defer(conn, item, error.retry_after)
            logger.info("deferred: rate limited", extra=log)
            return
        except PermanentError as error:
            with db.transaction() as conn:
                work.fail(conn, item, describe(error))
            logger.warning("failed for good: %s", describe(error), extra=log)
            return
        except Exception as error:
            with db.transaction() as conn:
                status = work.retry_later(conn, item, describe(error))
            logger.exception("attempt %d failed, row now %s", item.attempt, status, extra=log)
            return

        if result is None:
            raise AssertionError("no classification and no error")
        with db.transaction() as conn:
            saved = work.complete(conn, item, result, self._prompt_version, self._model)
        if saved:
            logger.info("done: %s", result.label, extra=log)
        else:
            logger.warning("result dropped: the claim was lost while working", extra=log)
