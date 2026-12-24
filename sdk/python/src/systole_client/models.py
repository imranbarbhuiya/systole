from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Generic, Literal, Required, TypeAlias, TypedDict, TypeVar

JSON: TypeAlias = str | int | float | bool | None | list["JSON"] | dict[str, "JSON"]
KnownJobState = Literal[
    "scheduled", "ready", "active", "waiting", "completed", "failed", "cancelled", "held", "blocked"
]
# "unknown" is a state of a newer server that this version doesn't know.
JobState = Literal[KnownJobState, "unknown"]
OnLost = Literal["retry", "hold"]
When = Literal["completed", "finished"]
T = TypeVar("T")
Validator: TypeAlias = Callable[[JSON], T]


class BackoffOptions(TypedDict, total=False):
    kind: Literal["fixed", "exponential"]
    base_ms: int
    max_ms: int


class After(TypedDict, total=False):
    """The jobs that have to be done first. By default each must complete."""

    jobs: Required[list[str]]
    when: When


class JobOptions(TypedDict, total=False):
    group: str
    name: str
    priority: int
    delay_ms: int
    run_at: int | datetime
    max_attempts: int
    backoff: BackoffOptions
    unique_key: str
    unique_for_ms: int
    on_duplicate: Literal["keep", "replace"]
    on_lost: OnLost
    after: After
    traceparent: str | None


class NewJob(JobOptions, total=False):
    queue: Required[str]
    payload: object


class JobFilter(TypedDict, total=False):
    queue: str
    group: str
    state: KnownJobState
    name: str
    before: str
    limit: int


class RateLimit(TypedDict):
    limit: int
    per_ms: int


class Push(TypedDict):
    url: str
    secret: str


class QueueSettings(TypedDict, total=False):
    paused: bool
    max_active: int
    max_active_per_group: int
    rate_limit: RateLimit | None
    push: Push | None
    keep_done_ms: int | None
    keep_failed_ms: int | None
    redact_after_ms: int | None


class ScheduleSettings(TypedDict, total=False):
    cron: str
    every_ms: int
    timezone: str
    paused: bool


@dataclass(frozen=True, slots=True)
class Enqueued:
    id: str
    duplicate: bool
    replaced: bool = False


@dataclass(frozen=True, slots=True)
class EnqueuedThen:
    jobs: list[Enqueued]
    then: Enqueued


@dataclass(frozen=True, slots=True)
class AwaitedJob:
    """A job named in `after`. Its state is None if it was deleted."""

    id: str
    state: JobState | None
    waiting: bool


@dataclass(frozen=True, slots=True)
class JobInfo:
    id: str
    queue: str
    group: str | None
    name: str
    attempt: int
    max_attempts: int


@dataclass(frozen=True, slots=True)
class Backoff:
    kind: Literal["fixed", "exponential"]
    base_ms: int
    max_ms: int


@dataclass(frozen=True, slots=True)
class JobSummary(JobInfo):
    state: JobState
    priority: int
    run_at: int
    worker: str | None
    lease_until: int | None
    backoff: Backoff
    on_lost: OnLost | Literal["unknown"] | None
    unique_key: str | None
    schedule: str | None
    created_at: int
    started_at: int | None
    finished_at: int | None
    progress: int
    error: str | None
    #: The W3C trace context it was added with.
    traceparent: str | None
    #: Its payload, result, errors, steps and signals were removed.
    redacted: bool


@dataclass(frozen=True, slots=True)
class Attempt:
    attempt: int
    worker: str
    started_at: int
    ended_at: int
    #: Empty once the job is redacted.
    error: str


@dataclass(frozen=True, slots=True)
class Step:
    key: str
    result: JSON


@dataclass(frozen=True, slots=True)
class Signal:
    name: str
    payload: JSON


@dataclass(frozen=True, slots=True)
class Job(JobSummary):
    payload: JSON
    result: JSON
    attempts: list[Attempt]
    steps: list[Step]
    signals: list[Signal]
    after: list[AwaitedJob] | None


@dataclass(frozen=True, slots=True)
class Claim(JobInfo):
    lease: str
    payload: JSON
    lease_until: int
    steps: list[Step]
    signals: list[Signal]
    after: list[AwaitedJob] | None
    on_lost: OnLost | Literal["unknown"] | None
    traceparent: str | None


@dataclass(frozen=True, slots=True)
class SignalResult(Generic[T]):
    timed_out: bool
    payload: T | None = None


@dataclass(frozen=True, slots=True)
class Counts:
    ready: int
    active: int
    waiting: int
    completed: int
    failed: int
    cancelled: int
    held: int
    blocked: int


@dataclass(frozen=True, slots=True)
class Queue:
    name: str
    paused: bool
    max_active: int
    max_active_per_group: int
    rate_limit: RateLimit | None
    push: dict[str, str] | None
    counts: Counts
    #: Since when the oldest job that could run has been able to. None without one, and before server 0.2.
    oldest_ready_at: int | None = None
    #: When completed and cancelled jobs are deleted. None is the server's own time.
    keep_done_ms: int | None = None
    #: The same for failed jobs.
    keep_failed_ms: int | None = None
    #: When finished jobs are redacted. 0 is at once, None never.
    redact_after_ms: int | None = None


@dataclass(frozen=True, slots=True)
class Schedule:
    name: str
    cron: str | None
    every_ms: int | None
    timezone: str | None
    job: dict[str, JSON]
    paused: bool
    next_at: int
    last_at: int | None
    last_job: str | None


@dataclass(frozen=True, slots=True)
class PushedJob:
    id: str
    queue: str
    name: str
    attempt: int
    payload: JSON
    #: The W3C trace context the job was added with. It comes from a header that the signature doesn't cover,
    #: so use it for tracing only. None if it is missing or malformed.
    traceparent: str | None = None
