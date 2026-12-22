from collections import deque
from typing import Protocol

from flow_poc.models import WorkMessage


class Publisher(Protocol):
    def publish(self, message: WorkMessage) -> None: ...


class InMemoryQueue:
    """Stands in for a Pub/Sub topic in local runs and tests."""

    def __init__(self) -> None:
        self._messages: deque[WorkMessage] = deque()

    def publish(self, message: WorkMessage) -> None:
        self._messages.append(message)

    def pop(self) -> WorkMessage | None:
        return self._messages.popleft() if self._messages else None

    def __len__(self) -> int:
        return len(self._messages)
