"""The numbers that are policy, not mechanism. Changing behaviour means changing one of these."""

from datetime import timedelta

from flow_poc.models import WorkClass

MAX_ATTEMPTS = 5
RETRY_WAITS_SECONDS = (10, 100, 1000, 3600)

QUEUED_LEASE = timedelta(minutes=15)
RUNNING_LEASE = timedelta(minutes=10)
SWEEP_GRACE = timedelta(minutes=5)

CLASS_WEIGHTS = {WorkClass.FRESH: 3, WorkClass.BACKLOG: 1}
