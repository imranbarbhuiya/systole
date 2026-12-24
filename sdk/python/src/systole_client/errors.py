from typing import Literal, Self

ErrorCode = Literal[
    "invalid",
    "unauthorized",
    "forbidden",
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
        self._answer_lost = False

    def __reduce__(self) -> tuple[type[Self], tuple[ErrorCode, str, int | None], dict[str, object]]:
        return type(self), (self.code, str(self), self.status), vars(self)

    @property
    def outcome_unknown(self) -> bool:
        """Could the write have happened?"""
        return (
            self._answer_lost
            or self.code in ("network", "commit_unknown")
            or (
                self.code == "unexpected_response"
                and (self.status is None or self.status >= 500 or self.status < 400)
            )
        )

    @property
    def _bad_request(self) -> bool:
        """Will nobody ever take this request as it is? A proxy may have a size limit of its own."""
        return self.code in ("invalid", "too_large") or self.status == 413


class JobError(Exception):
    """Raise in a handler to choose whether and when the job runs again."""

    def __init__(self, message: str, *, retry: bool = True, retry_in_ms: int | None = None):
        super().__init__(message)
        self.retry = retry
        self.retry_in_ms = retry_in_ms


class InvalidPayloadError(JobError):
    """A payload that its validator refused. The message may quote it, so it stays out of traces."""


class OutcomeUnknownError(Exception):
    """Raise in a handler that can't tell whether its work happened.

    A payment request that got no answer is one. The job is then `held` until a person settles,
    retries or cancels it. It also counts as the cause or context of another error, unless that is a
    `JobError`. If the server can't be reached until the lease is over, it doesn't hear of this, and
    only a job with `on_lost="hold"` is sure not to run again. Servers before 0.3 can't hold a job, so
    there it fails for good.
    """


def asks_to_hold(error: BaseException | None) -> bool:
    seen: set[int] = set()
    left: list[BaseException | None] = [error]
    while left:
        error = left.pop()
        # A JobError is a decision of its own.
        if error is None or id(error) in seen or isinstance(error, JobError):
            continue
        if isinstance(error, OutcomeUnknownError):
            return True
        seen.add(id(error))
        # The same chain that a traceback shows.
        left.append(error.__cause__ or (None if error.__suppress_context__ else error.__context__))
        if isinstance(error, BaseExceptionGroup):
            left.extend(error.exceptions)
    return False


class JobCancelledError(Exception):
    """The server confirmed that somebody cancelled this job."""


class LeaseLostError(Exception):
    """Another worker may already be running this job."""


class WorkerStoppedError(Exception):
    """The worker's shutdown deadline passed.

    Let it through to give the job back without using an attempt. A job with `on_lost="hold"` is held
    instead, because it was cut off in the middle.
    """


class SwallowedParkError(Exception):
    """A handler went on after parking its job."""


class WebhookVerificationError(Exception):
    """The webhook is too old, unsigned or malformed."""
