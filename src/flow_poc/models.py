from dataclasses import dataclass
from enum import StrEnum
from uuid import UUID


class Step(StrEnum):
    CLASSIFY = "classify"


class WorkClass(StrEnum):
    FRESH = "fresh"
    BACKLOG = "backlog"


class Status(StrEnum):
    WAITING = "waiting"
    QUEUED = "queued"
    RUNNING = "running"
    DONE = "done"
    FAILED = "failed"
    QUARANTINED = "quarantined"


class Exposure(StrEnum):
    PRIVATE = "private"
    INTERNAL = "internal"
    EXTERNAL = "external"
    PUBLIC = "public"


class Label(StrEnum):
    PUBLIC = "public"
    INTERNAL = "internal"
    CONFIDENTIAL = "confidential"
    RESTRICTED = "restricted"


@dataclass(frozen=True)
class Classification:
    label: Label
    reason: str


@dataclass(frozen=True)
class WorkMessage:
    """A pointer to a work row. The row holds the state, the message holds none."""

    tenant_id: UUID
    work_item_id: UUID
    schema_version: int = 1


@dataclass(frozen=True)
class ClaimedItem:
    work_item_id: UUID
    file_id: UUID
    content_hash: str
    attempt: int
