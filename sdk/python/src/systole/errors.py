from typing import Literal

ErrorCode = Literal[
    "invalid",
    "unauthorized",
    "not_found",
    "conflict",
    "lease_lost",
    "too_large",
    "overloaded",
    "commit_unknown",
    "unexpected_response",
    "network",
]


class SystoleError(Exception):
    """The server refused a call or the client couldn't read its answer."""

    def __init__(self, code: ErrorCode, message: str, status: int | None = None):
        super().__init__(message)
        self.code = code
        self.status = status

    @property
    def outcome_unknown(self) -> bool:
        """Could the write have happened?"""
        return self.code in ("network", "commit_unknown") or (
            self.code == "unexpected_response"
            and (self.status is None or self.status >= 500 or self.status < 400)
        )


class JobError(Exception):
    """Raise in a handler to choose whether and when the job runs again."""

    def __init__(self, message: str, *, retry: bool = True, retry_in_ms: int | None = None):
        super().__init__(message)
        self.retry = retry
        self.retry_in_ms = retry_in_ms


class JobCancelledError(Exception):
    """The server confirmed that somebody cancelled this job."""


class LeaseLostError(Exception):
    """Another worker may already be running this job."""


class WorkerStoppedError(Exception):
    """The worker's shutdown deadline passed."""


class SwallowedParkError(Exception):
    """A handler went on after parking its job."""


class WebhookVerificationError(Exception):
    """The webhook is too old, unsigned or malformed."""
