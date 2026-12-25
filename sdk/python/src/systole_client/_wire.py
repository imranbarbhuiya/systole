import json
import re
from collections.abc import Callable
from dataclasses import fields as attributes
from typing import Literal, TypeVar, cast, get_args
from urllib.parse import quote

from .errors import ErrorCode, InvalidPayloadError, SystoleError
from .models import (
    JSON,
    Attempt,
    AwaitedJob,
    Backoff,
    Claim,
    Counts,
    Enqueued,
    Job,
    JobState,
    JobSummary,
    KnownJobState,
    OnLost,
    PushedJob,
    Queue,
    Schedule,
    Signal,
    Step,
    Validator,
)

T = TypeVar("T")
MAX_DELAY_MS = 315_360_000_000
_STATES = frozenset(get_args(KnownJobState))
_STATUS = {
    "invalid": 400,
    "unauthorized": 401,
    "forbidden": 403,
    "not_found": 404,
    "conflict": 409,
    "lease_lost": 409,
    "too_large": 413,
    "overloaded": 503,
    "commit_unknown": 503,
}
_CONTROLS = re.compile(r"[\x00-\x1f\x7f-\x9f]")


def check_controls(value: str, field: str) -> None:
    if _CONTROLS.search(value):
        raise ValueError(f"{field} must not contain control characters")


def check_name(value: str, limit: int = 200) -> str:
    check_controls(value, "Name")
    if not 0 < len(value.encode()) <= limit or value in (".", ".."):
        raise ValueError(f"Expected a name of 1 to {limit} bytes, got {value!r}")
    return value


# Version, trace, span and flags. A later version than 00 may have more after them.
_TRACEPARENT = re.compile(
    "(?!ff)([0-9a-f]{2})-(?!0{32})([0-9a-f]{32})-(?!0{16})([0-9a-f]{16})-([0-9a-f]{2})(-[!-~]{0,144})?"
)


def parse_traceparent(value: str) -> tuple[int, int, int] | None:
    """The trace id, span id and flags, by the rules of the server."""
    match = _TRACEPARENT.fullmatch(value)
    if match is None or (match[1] == "00" and match[5] is not None):
        return None
    return int(match[2], 16), int(match[3], 16), int(match[4], 16)


def valid_duration(value: int) -> bool:
    return type(value) is int and 0 <= value <= MAX_DELAY_MS


def segment(name: str) -> str:
    return quote(check_name(name), safe="")


_encoder = json.JSONEncoder(separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def encode(value: object) -> bytes:
    return _encoder.encode(value).encode()


def _invalid_number(value: str) -> None:
    raise ValueError(value)


_decoder = json.JSONDecoder(parse_constant=_invalid_number)


def decode(data: bytes) -> JSON:
    return cast(JSON, _decoder.decode(data.decode()))


def validate(validator: Validator[T], value: JSON) -> T:
    try:
        return validator(value)
    except Exception as error:
        raise InvalidPayloadError(f"Invalid payload: {error}", retry=False) from error


def unexpected(what: str) -> SystoleError:
    return SystoleError("unexpected_response", f"Expected {what} in the server's answer")


def refusal(data: JSON, status: int | None = None) -> SystoleError:
    if isinstance(data, dict) and isinstance(error := data.get("error"), dict):
        code, message = error.get("code"), error.get("message")
        if (
            isinstance(code, str)
            and code in _STATUS
            and isinstance(message, str)
            and (status is None or _STATUS[code] == status)
        ):
            return SystoleError(cast(ErrorCode, code), message, status)
    return SystoleError("unexpected_response", f"Unrecognized error (HTTP {status})", status)


def fields(value: JSON) -> dict[str, JSON]:
    if not isinstance(value, dict):
        raise unexpected("an object")
    return value


def read(obj: dict[str, JSON], key: str, kind: type[T]) -> T:
    value = obj.get(key)
    if type(value) is not kind:
        raise unexpected(key)
    return value


def optional(obj: dict[str, JSON], key: str, kind: type[T]) -> T | None:
    return None if obj.get(key) is None else read(obj, key, kind)


def items(obj: dict[str, JSON], key: str, parse: Callable[[dict[str, JSON]], T]) -> list[T]:
    values = obj.get(key)
    if not isinstance(values, list):
        raise unexpected(key)
    return [parse(fields(v)) for v in values]


def state(obj: dict[str, JSON]) -> JobState:
    value = read(obj, "state", str)
    # One state from a newer server must not make a whole list unreadable.
    return cast(JobState, value) if value in _STATES else "unknown"


def _on_lost(obj: dict[str, JSON]) -> OnLost | Literal["unknown"] | None:
    value = optional(obj, "on_lost", str)
    return cast(OnLost, value) if value in ("retry", "hold") else None if value is None else "unknown"


def _awaited(obj: dict[str, JSON]) -> AwaitedJob:
    return AwaitedJob(
        read(obj, "id", str), None if obj.get("state") is None else state(obj), read(obj, "waiting", bool)
    )


def _after(obj: dict[str, JSON]) -> list[AwaitedJob] | None:
    return None if obj.get("after") is None else items(obj, "after", _awaited)


def ok(obj: dict[str, JSON]) -> None:
    if obj.get("ok") is not True:
        raise unexpected("ok")


def enqueued(obj: dict[str, JSON]) -> Enqueued:
    job_id = obj.get("id")
    dup = obj.get("duplicate")
    rep = obj.get("replaced")
    if type(job_id) is not str:
        raise unexpected("id")
    if type(dup) is not bool:
        raise unexpected("duplicate")
    if rep is None:
        return Enqueued(job_id, dup, False)
    if type(rep) is not bool:
        raise unexpected("replaced")
    return Enqueued(job_id, dup, rep)


def enqueued_many(obj: dict[str, JSON], count: int) -> list[Enqueued]:
    values = obj.get("jobs")
    if type(values) is not list:
        raise unexpected("jobs")
    if len(values) != count:
        raise unexpected(f"{count} jobs")
    out: list[Enqueued] = []
    append = out.append
    for v in values:
        if type(v) is not dict:
            raise unexpected("an object")
        job_id = v.get("id")
        dup = v.get("duplicate")
        rep = v.get("replaced")
        if type(job_id) is not str:
            raise unexpected("id")
        if type(dup) is not bool:
            raise unexpected("duplicate")
        if rep is None:
            append(Enqueued(job_id, dup, False))
        elif type(rep) is bool:
            append(Enqueued(job_id, dup, rep))
        else:
            raise unexpected("replaced")
    return out


def _step(obj: dict[str, JSON]) -> Step:
    return Step(read(obj, "key", str), obj.get("result"))


def _signal(obj: dict[str, JSON]) -> Signal:
    return Signal(read(obj, "name", str), obj.get("payload"))


def _attempt(obj: dict[str, JSON]) -> Attempt:
    return Attempt(
        read(obj, "attempt", int),
        read(obj, "worker", str),
        read(obj, "started_at", int),
        read(obj, "ended_at", int),
        read(obj, "error", str),
    )


def claim(obj: dict[str, JSON]) -> Claim:
    raw_id = obj.get("id")
    if type(raw_id) is not str:
        raise unexpected("id")
    if _CONTROLS.search(raw_id) or not 0 < len(raw_id.encode()) <= 200 or raw_id in (".", ".."):
        raise unexpected("a valid job id")
    queue = obj.get("queue")
    group = obj.get("group")
    name = obj.get("name")
    attempt = obj.get("attempt")
    max_attempts = obj.get("max_attempts")
    lease = obj.get("lease")
    lease_until = obj.get("lease_until")
    steps_raw = obj.get("steps")
    signals_raw = obj.get("signals")
    after_raw = obj.get("after")
    on_lost_raw = obj.get("on_lost")
    traceparent = obj.get("traceparent")
    if (
        type(queue) is not str
        or (group is not None and type(group) is not str)
        or type(name) is not str
        or type(attempt) is not int
        or type(max_attempts) is not int
        or type(lease) is not str
        or type(lease_until) is not int
        or type(steps_raw) is not list
        or type(signals_raw) is not list
        or (traceparent is not None and type(traceparent) is not str)
    ):
        # Fall back to field-by-field helpers to produce the exact expected field name in the error.
        return Claim(
            raw_id,
            read(obj, "queue", str),
            optional(obj, "group", str),
            read(obj, "name", str),
            read(obj, "attempt", int),
            read(obj, "max_attempts", int),
            read(obj, "lease", str),
            obj.get("payload"),
            read(obj, "lease_until", int),
            items(obj, "steps", _step),
            items(obj, "signals", _signal),
            _after(obj),
            _on_lost(obj),
            optional(obj, "traceparent", str),
        )
    if on_lost_raw is None:
        on_lost: OnLost | Literal["unknown"] | None = None
    elif on_lost_raw == "retry" or on_lost_raw == "hold":
        on_lost = cast(OnLost, on_lost_raw)
    elif type(on_lost_raw) is str:
        on_lost = "unknown"
    else:
        raise unexpected("on_lost")
    steps = [_step(fields(v)) for v in steps_raw] if steps_raw else []
    signals = [_signal(fields(v)) for v in signals_raw] if signals_raw else []
    after = None if after_raw is None else items(obj, "after", _awaited)
    return Claim(
        raw_id,
        queue,
        group,
        name,
        attempt,
        max_attempts,
        lease,
        obj.get("payload"),
        lease_until,
        steps,
        signals,
        after,
        on_lost,
        traceparent,
    )


def summary(obj: dict[str, JSON]) -> JobSummary:
    b = fields(obj.get("backoff"))
    kind = read(b, "kind", str)
    if kind not in ("fixed", "exponential"):
        raise unexpected("backoff kind")
    return JobSummary(
        read(obj, "id", str),
        read(obj, "queue", str),
        optional(obj, "group", str),
        read(obj, "name", str),
        read(obj, "attempt", int),
        read(obj, "max_attempts", int),
        state(obj),
        read(obj, "priority", int),
        read(obj, "run_at", int),
        optional(obj, "worker", str),
        optional(obj, "lease_until", int),
        Backoff(
            "fixed" if kind == "fixed" else "exponential", read(b, "base_ms", int), read(b, "max_ms", int)
        ),
        _on_lost(obj),
        optional(obj, "unique_key", str),
        optional(obj, "schedule", str),
        read(obj, "created_at", int),
        optional(obj, "started_at", int),
        optional(obj, "finished_at", int),
        read(obj, "progress", int),
        optional(obj, "error", str),
        optional(obj, "traceparent", str),
        optional(obj, "redacted", bool) or False,
    )


def job(obj: dict[str, JSON]) -> Job:
    overview = summary(obj)
    attrs = {field.name: getattr(overview, field.name) for field in attributes(overview)}
    return Job(
        **attrs,
        payload=obj.get("payload"),
        result=obj.get("result"),
        attempts=items(obj, "attempts", _attempt),
        steps=items(obj, "steps", _step),
        signals=items(obj, "signals", _signal),
        after=_after(obj),
    )


def queue(obj: dict[str, JSON]) -> Queue:
    rate = fields(obj.get("rate_limit")) if obj.get("rate_limit") is not None else None
    push = fields(obj.get("push")) if obj.get("push") is not None else None
    counts = fields(obj.get("counts"))
    return Queue(
        read(obj, "name", str),
        read(obj, "paused", bool),
        read(obj, "max_active", int),
        optional(obj, "max_active_per_group", int) or 0,
        None if rate is None else {"limit": read(rate, "limit", int), "per_ms": read(rate, "per_ms", int)},
        None if push is None else {"url": read(push, "url", str)},
        Counts(
            read(counts, "ready", int),
            read(counts, "active", int),
            read(counts, "waiting", int),
            read(counts, "completed", int),
            read(counts, "failed", int),
            read(counts, "cancelled", int),
            optional(counts, "held", int) or 0,
            optional(counts, "blocked", int) or 0,
        ),
        optional(obj, "oldest_ready_at", int),
        optional(obj, "keep_done_ms", int),
        optional(obj, "keep_failed_ms", int),
        optional(obj, "redact_after_ms", int),
    )


def schedule(obj: dict[str, JSON]) -> Schedule:
    template = fields(obj.get("job"))
    read(template, "queue", str)
    optional(template, "group", str)
    return Schedule(
        read(obj, "name", str),
        optional(obj, "cron", str),
        optional(obj, "every_ms", int),
        optional(obj, "timezone", str),
        template,
        read(obj, "paused", bool),
        read(obj, "next_at", int),
        optional(obj, "last_at", int),
        optional(obj, "last_job", str),
    )


def pushed(obj: dict[str, JSON]) -> PushedJob:
    if "payload" not in obj:
        raise unexpected("payload")
    return PushedJob(
        read(obj, "id", str),
        read(obj, "queue", str),
        read(obj, "name", str),
        read(obj, "attempt", int),
        obj["payload"],
    )
