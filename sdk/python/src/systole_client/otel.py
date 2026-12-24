"""Trace jobs with OpenTelemetry. Install it with `pip install "systole-client[otel]"`.

The names follow the messaging conventions of OpenTelemetry 1.46, which are still in development. Payloads,
results, groups and unique keys stay out, because they may be private.
"""

import asyncio
import logging
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from contextvars import Token
from typing import Literal, TypeVar

from opentelemetry import context as contexts
from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.trace import Link, Span, SpanContext, SpanKind, Status, StatusCode, TraceFlags, Tracer
from opentelemetry.util.types import AttributeValue

from ._tracing import AddSpan, AttemptSpan, Outcome
from ._wire import parse_traceparent
from .errors import InvalidPayloadError, JobError, SystoleError
from .models import Claim, Enqueued

__all__ = ["OpenTelemetry"]

T = TypeVar("T")
Attributes = dict[str, AttributeValue]
_log = logging.getLogger(__name__)


class OpenTelemetry:
    """Trace jobs from where they are added to every attempt that runs them.

    `Client(tracing=OpenTelemetry())`. Without a tracer_provider it takes the one your app has set when a
    span starts. A tracer that raises never fails or repeats a job. The error goes to the log.
    """

    def __init__(self, tracer_provider: trace.TracerProvider | None = None):
        self._provider = tracer_provider

    def _tracer(self) -> Tracer:
        return (self._provider or trace.get_tracer_provider()).get_tracer("systole-client")

    def add(
        self, kind: Literal["one", "batch"], jobs: Sequence[dict[str, object]], server: tuple[str, int]
    ) -> AddSpan | None:
        # The producer of a job with a traceparent of its own is a span somewhere else.
        if all(job.get("traceparent") is not None for job in jobs):
            return None
        return _safe(lambda: _Add(self._tracer(), kind == "batch", jobs, server))

    def attempt(self, job: Claim, worker: str, server: tuple[str, int]) -> AttemptSpan | None:
        return _safe(lambda: _Attempt(self._tracer(), job, worker, server))


def _safe(call: Callable[[], T]) -> T | None:
    """Whatever a tracer raises must not reach the job."""
    try:
        return call()
    except Exception:
        _log.exception("The tracer raised an exception")
        return None


class _Add:
    def __init__(
        self, tracer: Tracer, batch: bool, jobs: Sequence[dict[str, object]], server: tuple[str, int]
    ):
        operation = "create" if batch else "send"
        self.spans = [
            None
            if job.get("traceparent") is not None
            else _safe(
                lambda job=job: tracer.start_span(  # type: ignore[misc]
                    f"{operation} {job['queue']}",
                    kind=SpanKind.PRODUCER,
                    attributes=_attributes(operation, job["queue"], server) | _name(job.get("name")),
                )
            )
            for job in jobs
        ]
        self.request = _safe(lambda: self._batch(tracer, jobs, server)) if batch else None
        self.traceparents = [
            None if span is None else _safe(lambda span=span: _traceparent(span))  # type: ignore[misc]
            for span in self.spans
        ]

    def _batch(self, tracer: Tracer, jobs: Sequence[dict[str, object]], server: tuple[str, int]) -> Span:
        """The one request that carries jobs with spans of their own."""
        queue = jobs[0]["queue"] if len({str(job["queue"]) for job in jobs}) == 1 else None
        return tracer.start_span(
            "send" if queue is None else f"send {queue}",
            kind=SpanKind.CLIENT,
            attributes={**_attributes("send", queue, server), "messaging.batch.message_count": len(jobs)},
            links=[Link(span.get_span_context()) for span in self.spans if span is not None],
        )

    def added(self, answers: Sequence[Enqueued]) -> None:
        for span, answer in zip(self.spans, answers, strict=False):
            if span is not None:
                _set(span, "messaging.message.id", answer.id)
                _safe(lambda: span.end())
        if (request := self.request) is not None:
            _safe(lambda: request.end())

    def failed(self, error: BaseException) -> None:
        # One request failed, so its exception is told once.
        for span in self.spans:
            if span is not None:
                _fail(span, error, record=self.request is None)
        if self.request is not None:
            _fail(self.request, error)


class _Attempt:
    stopped: BaseException | None = None

    def __init__(self, tracer: Tracer, job: Claim, worker: str, server: tuple[str, int]):
        # Never the worker's own context: that has nothing to do with this job.
        parent = _parent(job.traceparent)
        self.tracer = tracer
        self.span = tracer.start_span(
            f"process {job.queue}",
            context=parent,
            kind=SpanKind.CONSUMER,
            attributes={
                **_attributes("process", job.queue, server),
                "messaging.message.id": job.id,
                "messaging.client.id": worker,
                **_name(job.name),
                "systole.job.attempt": job.attempt,
            },
        )
        self.context = trace.set_span_in_context(self.span, parent)
        self.ended = False

    def active(self) -> "_Active":
        return _Active(self.context)

    @contextmanager
    def step(self, key: str) -> Iterator[None]:
        def start() -> tuple[Span, Context]:
            # A thread that the handler started by itself has no current span.
            here = contexts.get_current()
            parent = here if trace.get_current_span(here).get_span_context().is_valid else self.context
            span = self.tracer.start_span(f"step {key}", context=parent, attributes={"systole.step.key": key})
            return span, trace.set_span_in_context(span, parent)

        started = _safe(start)
        if started is None:
            yield
            return
        span, inside = started
        try:
            with _Active(inside):
                yield
        except BaseException as error:
            # A worker that gives up on a handler cancels it.
            if self.stopped is not None and (
                self.stopped in (error, error.__cause__) or isinstance(error, asyncio.CancelledError)
            ):
                _safe(lambda: span.end())
            else:
                _fail(span, error)
            raise
        _safe(lambda: span.end())

    def end(self, outcome: Outcome, error: BaseException | None = None) -> None:
        if self.ended:
            return
        self.ended = True
        _set(self.span, "systole.job.outcome", outcome)
        if outcome == "failed" and error is not None:
            _fail(self.span, error)
        else:
            _safe(lambda: self.span.end())


class _Active:
    """Like opentelemetry.trace.use_span, but a broken context can't stop what runs inside."""

    def __init__(self, context: Context):
        self.context = context
        self.token: Token[Context] | None = None

    def __enter__(self) -> None:
        self.token = _safe(lambda: contexts.attach(self.context))

    def __exit__(self, *exc: object) -> None:
        if (token := self.token) is not None:
            _safe(lambda: contexts.detach(token))


def _set(span: Span, key: str, value: AttributeValue) -> None:
    _safe(lambda: span.set_attribute(key, value))


def _fail(span: Span, error: BaseException, record: bool = True) -> None:
    if isinstance(error, InvalidPayloadError):
        error = JobError("Invalid payload")  # The validator's message may quote the payload.
    _set(span, "error.type", _type(error))
    if record:
        _safe(lambda: span.record_exception(error))
    _safe(lambda: span.set_status(Status(StatusCode.ERROR, str(error))))
    _safe(lambda: span.end())


def _type(error: BaseException) -> str:
    if isinstance(error, SystoleError):
        return error.code
    kind = type(error)
    return kind.__qualname__ if kind.__module__ == "builtins" else f"{kind.__module__}.{kind.__qualname__}"


def _attributes(operation: str, queue: object, server: tuple[str, int]) -> Attributes:
    attributes: Attributes = {
        "messaging.system.name": "systole",
        "messaging.operation.name": operation,
        "messaging.operation.type": operation,
        "server.address": server[0],
        "server.port": server[1],
    }
    if queue is not None:
        attributes["messaging.destination.name"] = str(queue)
    return attributes


def _name(name: object) -> Attributes:
    return {"systole.job.name": str(name)} if name else {}


def _traceparent(span: Span) -> str | None:
    """Written by hand: a job has room for this header only, whichever propagators the app uses."""
    context = span.get_span_context()
    if not context.is_valid:
        return None
    return f"00-{context.trace_id:032x}-{context.span_id:016x}-{context.trace_flags & 0xFF:02x}"


def _parent(traceparent: str | None) -> Context:
    found = parse_traceparent(traceparent or "")
    if found is None:
        return Context()
    trace_id, span_id, flags = found
    parent = SpanContext(trace_id, span_id, is_remote=True, trace_flags=TraceFlags(flags))
    return trace.set_span_in_context(trace.NonRecordingSpan(parent), Context())
