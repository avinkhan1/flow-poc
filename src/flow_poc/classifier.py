from datetime import timedelta
from typing import Protocol

from flow_poc.models import Classification, Label


class PermanentError(Exception):
    """The file can never be processed. A retry cannot help."""


class TransientError(Exception):
    """The call failed for a reason that may pass. Worth another attempt later."""


class RateLimitedError(Exception):
    """The provider said slow down. This is not a failed attempt."""

    def __init__(self, retry_after: timedelta) -> None:
        super().__init__(f"rate limited, retry after {retry_after.total_seconds():.0f}s")
        self.retry_after = retry_after


class Classifier(Protocol):
    def classify(self, text: str) -> Classification: ...


KEYWORD_RULES: tuple[tuple[Label, tuple[str, ...]], ...] = (
    (Label.RESTRICTED, ("passport", "social security", "password", "private key")),
    (Label.CONFIDENTIAL, ("salary", "contract", "invoice", "customer list")),
    (Label.INTERNAL, ("roadmap", "meeting notes", "draft")),
)


class KeywordClassifier:
    """Stands in for the LLM call so the pipeline runs without a provider."""

    def classify(self, text: str) -> Classification:
        if not text.strip():
            raise PermanentError("no text to classify")
        lowered = text.lower()
        for label, keywords in KEYWORD_RULES:
            for keyword in keywords:
                if keyword in lowered:
                    return Classification(label, f"mentions '{keyword}'")
        return Classification(Label.PUBLIC, "no sensitive term found")
