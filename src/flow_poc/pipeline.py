"""Runs the Dispatcher and one worker in a single process, joined by an in-memory queue."""

import logging
import time

from flow_poc.classifier import KeywordClassifier
from flow_poc.config import Settings
from flow_poc.db import open_pool
from flow_poc.dispatcher import Dispatcher
from flow_poc.queue import InMemoryQueue
from flow_poc.worker import Worker

logger = logging.getLogger(__name__)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    settings = Settings()
    queue = InMemoryQueue()
    dispatcher = Dispatcher(
        open_pool(settings.dispatcher_database_url, max_size=2),
        queue,
        capacity=settings.classify_capacity,
    )
    worker = Worker(
        open_pool(settings.app_database_url, max_size=2),
        KeywordClassifier(),
        prompt_version=settings.prompt_version,
        model=settings.model,
    )
    while True:
        dispatcher.sweep()
        released = dispatcher.run_round()
        while (message := queue.pop()) is not None:
            worker.handle(message)
        if released:
            logger.info("round finished: %d released", released)
        time.sleep(settings.dispatch_interval_seconds)


if __name__ == "__main__":
    main()
