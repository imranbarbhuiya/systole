"""What the client asks of a tracer. systole_client.otel has the only implementation."""

from collections.abc import Sequence
from contextlib import AbstractContextManager
from typing import Literal, Protocol

from .models import Claim, Enqueued

# How an attempt ended. Only "failed" is an error. "lease_lost" is also an end that the server never heard of,
# and "released" a job that a stopping worker gave back.
Outcome = Literal["completed", "failed", "sleeping", "waiting", "held", "cancelled", "lease_lost", "released"]


class AddSpan(Protocol):
    @property
    def traceparents(self) -> Sequence[str | None]:
        """For each job in order. None leaves the job as it is."""

    def added(self, answers: Sequence[Enqueued]) -> None: ...
    def failed(self, error: BaseException) -> None: ...


class AttemptSpan(Protocol):
    def active(self) -> AbstractContextManager[None]:
        """Make it the current span of a handler."""

    def step(self, key: str) -> AbstractContextManager[None]: ...
    def end(self, outcome: Outcome, error: BaseException | None = None) -> None: ...

    #: Set once the handler was told to stop, to tell that from a failure of its own.
    stopped: BaseException | None


class Tracing(Protocol):
    """Makes spans for a client and its workers. systole_client.otel.OpenTelemetry is one.

    None of its methods may raise.
    """

    def add(
        self, kind: Literal["one", "batch"], jobs: Sequence[dict[str, object]], server: tuple[str, int]
    ) -> AddSpan | None: ...
    def attempt(self, job: Claim, worker: str, server: tuple[str, int]) -> AttemptSpan | None: ...
