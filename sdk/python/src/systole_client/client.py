from __future__ import annotations

import asyncio
import os
import threading
from collections import deque
from collections.abc import Awaitable, Callable, Coroutine, Iterable, Mapping
from contextlib import suppress
from contextvars import Context as ContextVars
from datetime import datetime
from functools import wraps
from typing import Any, Concatenate, Literal, ParamSpec, Self, TypeVar, Unpack
from urllib.parse import urlencode

from . import _wire as wire
from ._batch import SyncWaiter, enqueuer
from ._http import Transport
from ._tracing import Tracing
from ._wire import encode, segment
from .errors import SystoleError
from .models import (
    JSON,
    Enqueued,
    EnqueuedThen,
    Job,
    JobFilter,
    JobOptions,
    JobState,
    JobSummary,
    NewJob,
    Queue,
    QueueSettings,
    Schedule,
    ScheduleSettings,
    Validator,
    When,
)

P = ParamSpec("P")
T = TypeVar("T")


class AsyncClient:
    def __init__(
        self,
        url: str | None = None,
        *,
        token: str | None = None,
        timeout: float = 10,
        retries: int = 3,
        validators: Mapping[str, Validator[object]] | None = None,
        tracing: Tracing | None = None,
    ):
        self._http = Transport(url, token, timeout, retries)
        self._batches = (enqueuer(self._http, False), enqueuer(self._http, True))
        self._validators = dict(validators or {})
        self._tracing = tracing

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    async def close(self) -> None:
        for batch in self._batches:
            await batch.close()
        await self._http.close()

    def _job(self, job: NewJob) -> dict[str, object]:
        wire.check_name(job["queue"])
        body: dict[str, object] = dict(job)
        for field in ("name", "group", "unique_key"):
            if isinstance(value := body.get(field), str):
                wire.check_controls(value, field)
        if isinstance(at := job.get("run_at"), datetime):
            body["run_at"] = int(at.timestamp() * 1000)
        if "traceparent" in body and body["traceparent"] is None:
            del body["traceparent"]  # So that ctx.traceparent can be passed on as it is.
        validator = self._validators.get(job.get("name", ""))
        if validator is not None:
            # Check the same value the worker will see. Only the handler gets the transformed value.
            wire.validate(validator, wire.decode(encode(job.get("payload"))))
        return body

    def _job_for_enqueue(self, queue: str, payload: object, options: Mapping[str, object]) -> dict[str, object]:
        wire.check_name(queue)
        body: dict[str, object] = {"queue": queue, "payload": payload}
        if options:
            body.update(options)
            for field in ("name", "group", "unique_key"):
                if isinstance(value := options.get(field), str):
                    wire.check_controls(value, field)
            if isinstance(at := options.get("run_at"), datetime):
                body["run_at"] = int(at.timestamp() * 1000)
            if "traceparent" in body and body["traceparent"] is None:
                del body["traceparent"]  # So that ctx.traceparent can be passed on as it is.
        if self._validators:
            name = body.get("name", "")
            validator = self._validators.get(name) if isinstance(name, str) else None
            if validator is not None:
                # Check the same value the worker will see. Only the handler gets the transformed value.
                wire.validate(validator, wire.decode(encode(payload)))
        return body

    async def enqueue(self, queue: str, payload: object = None, **options: Unpack[JobOptions]) -> Enqueued:
        """Add a job. Concurrent calls share requests and each gets its own answer.

        on_lost="hold" holds the job when its worker gets lost, for work that must not silently run
        twice. on_duplicate="replace" puts the new values into the job that has the unique_key, as long
        as no worker has had it. after keeps the job blocked until others are done. traceparent is the
        W3C trace context the job belongs to. With tracing it is set for you, and one that you give wins.
        These need server 0.3.
        """
        return await self._add(self._job_for_enqueue(queue, payload, options))

    async def enqueue_many(self, jobs: Iterable[NewJob]) -> list[Enqueued]:
        """Add up to 1,000 jobs atomically and return their ids in order."""
        bodies = [self._job(job) for job in jobs]
        if not bodies:
            return []
        return (await self._add_many(bodies))[0]

    async def enqueue_many_then(
        self, jobs: Iterable[NewJob], then: NewJob, *, when: When = "completed"
    ) -> EnqueuedThen:
        """Like enqueue_many, with one more job that runs after all of them.

        With when="finished" it also runs if some of them fail or are cancelled. If a job of the batch
        is a duplicate, it waits for the job that was already there. After an empty batch it can run at
        once. Repeated after a lost answer only if every job has a unique_key, the last one too.
        Needs server 0.3.
        """
        bodies = [self._job(job) for job in jobs]
        last = self._job(then)
        if not bodies:
            return EnqueuedThen([], await self._add(last))
        added, waiting = await self._add_many(bodies, last, when)
        assert waiting is not None
        return EnqueuedThen(added, waiting)

    async def _add(self, body: dict[str, object]) -> Enqueued:
        batch = self._batches[body.get("unique_key") is not None]
        if self._tracing is None:
            return await batch.add(encode(body))
        return await self._traced("one", [body], lambda: batch.add(encode(body)), lambda job: [job])

    async def _traced(
        self,
        kind: Literal["one", "batch"],
        bodies: list[dict[str, object]],
        send: Callable[[], Awaitable[T]],
        answers: Callable[[T], list[Enqueued]],
    ) -> T:
        """Send jobs inside their spans, each with its own traceparent."""
        assert self._tracing is not None
        span = self._tracing.add(kind, bodies, self._http.server)
        if span is None:
            return await send()
        for body, traceparent in zip(bodies, span.traceparents, strict=True):
            if traceparent is not None and body.get("traceparent") is None:
                body["traceparent"] = traceparent
        try:
            answer = await send()
        except BaseException as error:
            span.failed(error)
            raise
        span.added(answers(answer))
        return answer

    async def _add_many(
        self, bodies: list[dict[str, object]], then: dict[str, object] | None = None, when: str = "completed"
    ) -> tuple[list[Enqueued], Enqueued | None]:
        if len(bodies) > 1000:
            raise ValueError("At most 1,000 jobs per batch")
        batch: dict[str, object] = {"jobs": bodies}
        if then is not None:
            batch["then"] = {"job": then, "when": when}
        every = bodies if then is None else [*bodies, then]

        async def send() -> tuple[list[Enqueued], Enqueued | None]:
            answer = await self._http.request(
                "POST",
                "/v1/jobs/batch",
                encode(batch),
                repeatable=all(job.get("unique_key") is not None for job in every),
            )
            jobs = wire.enqueued_many(answer, len(bodies))
            return jobs, None if then is None else wire.enqueued(wire.fields(answer.get("then")))

        if self._tracing is None:
            return await send()
        return await self._traced(
            "batch", every, send, lambda added: added[0] if added[1] is None else [*added[0], added[1]]
        )

    async def get_job(self, job_id: str) -> Job | None:
        try:
            return wire.job(await self._http.request("GET", f"/v1/jobs/{segment(job_id)}", repeatable=True))
        except SystoleError as error:
            if error.code == "not_found":
                return None
            raise

    async def list_jobs(self, **filters: Unpack[JobFilter]) -> list[JobSummary]:
        """Newest first. Pass the last id as before to get the next page."""
        path = "/v1/jobs" + ("?" + urlencode(filters) if filters else "")
        return wire.items(await self._http.request("GET", path, repeatable=True), "jobs", wire.summary)

    async def get_job_by_key(self, queue: str, unique_key: str) -> JobSummary | None:
        """The job that has this key now. With unique_for_ms it can be a finished one. Needs server 0.3."""
        path = "/v1/jobs?" + urlencode(self._key(queue, unique_key))
        jobs = wire.items(await self._http.request("GET", path, repeatable=True), "jobs", wire.summary)
        return jobs[0] if jobs else None

    async def cancel_by_key(self, queue: str, unique_key: str) -> JobState:
        """Cancel the job that has this key now. Needs server 0.3.

        Not repeated after a lost answer, because another job may have the key by then.
        """
        body = encode(self._key(queue, unique_key))
        return wire.state(await self._http.request("POST", "/v1/jobs/cancel", body))

    async def run_by_key(self, queue: str, unique_key: str) -> JobState:
        """run_job for the job that has this key now. Needs server 0.3."""
        body = encode(self._key(queue, unique_key))
        return wire.state(await self._http.request("POST", "/v1/jobs/run", body))

    @staticmethod
    def _key(queue: str, unique_key: str) -> dict[str, str]:
        wire.check_controls(unique_key, "unique_key")
        return {"queue": wire.check_name(queue), "unique_key": unique_key}

    async def run_job(self, job_id: str) -> JobState:
        """Let a scheduled job go now, also one that waits for its next attempt. Needs server 0.3.

        Not repeated after a lost answer, because that could cut short the wait after another failure.
        """
        return wire.state(await self._http.request("POST", f"/v1/jobs/{segment(job_id)}/run"))

    async def settle(self, job_id: str, result: object = None) -> JobState:
        """Complete a held job, after you found out that it did its work. Needs server 0.3.

        Use retry to run it again instead, or cancel. Not repeated after a lost answer, because the job
        may have been retried and held again by then.
        """
        path = f"/v1/jobs/{segment(job_id)}/settle"
        return wire.state(await self._http.request("POST", path, encode({"result": result})))

    async def cancel(self, job_id: str) -> JobState:
        return wire.state(await self._http.request("POST", f"/v1/jobs/{segment(job_id)}/cancel"))

    async def retry(self, job_id: str) -> JobState:
        return wire.state(await self._http.request("POST", f"/v1/jobs/{segment(job_id)}/retry"))

    async def redact(self, job_id: str) -> JobState:
        """Remove the payload, result, errors, steps and signals of a finished job for good.

        The rest of the job stays, with redacted=True, but it can't be retried any more. A second time
        changes nothing. Needs server 0.3.
        """
        path = f"/v1/jobs/{segment(job_id)}/redact"
        return wire.state(await self._http.request("POST", path, repeatable=True))

    async def signal(self, job_id: str, name: str, payload: object = None) -> JobState:
        path = f"/v1/jobs/{segment(job_id)}/signals/{segment(name)}"
        return wire.state(await self._http.request("POST", path, encode(payload), repeatable=True))

    async def get_queue(self, name: str) -> Queue:
        return wire.queue(await self._http.request("GET", f"/v1/queues/{segment(name)}", repeatable=True))

    async def list_queues(self) -> list[Queue]:
        return wire.items(
            await self._http.request("GET", "/v1/queues", repeatable=True), "queues", wire.queue
        )

    async def update_queue(self, name: str, **settings: Unpack[QueueSettings]) -> None:
        """Change only what you name.

        keep_done_ms and keep_failed_ms say when completed or cancelled and failed jobs are deleted, and
        None is the server's own time. redact_after_ms redacts finished jobs that long after they ended, 0
        at once and None never. These three need server 0.3.
        """
        path = f"/v1/queues/{segment(name)}"
        wire.ok(await self._http.request("PUT", path, encode(settings), repeatable=True))

    async def list_schedules(self) -> list[Schedule]:
        answer = await self._http.request("GET", "/v1/schedules", repeatable=True)
        return wire.items(answer, "schedules", wire.schedule)

    async def put_schedule(self, name: str, job: NewJob, **settings: Unpack[ScheduleSettings]) -> None:
        path = f"/v1/schedules/{segment(name)}"
        body = encode({"job": self._job(job), **settings})
        wire.ok(await self._http.request("PUT", path, body, repeatable=True))

    async def delete_schedule(self, name: str) -> None:
        wire.ok(await self._http.request("DELETE", f"/v1/schedules/{segment(name)}"))

    async def run_schedule(self, name: str) -> None:
        wire.ok(await self._http.request("POST", f"/v1/schedules/{segment(name)}/run"))


class SyncCalls:
    """Run coroutines on the loop for callers in other threads.

    The loop's thread must not share a lock with them. When a signal handler raises, Python 3.14 can leave
    a `with lock:` locked, and the loop would wait for it forever.
    """

    def __init__(self, loop: asyncio.AbstractEventLoop):
        self.loop = loop
        self._pid = os.getpid()
        self._closed: BaseException | None = None

    @property
    def inherited(self) -> bool:
        return os.getpid() != self._pid

    def close(self, reason: BaseException | None = None) -> None:
        """Refuse calls that have not started yet."""
        if not self.inherited:
            self._closed = reason or RuntimeError("Client closed")

    def check(self) -> None:
        """May this thread make a call now?"""
        if self.inherited:
            raise RuntimeError("Create a new client after fork")
        if asyncio._get_running_loop() is self.loop:
            raise RuntimeError("A blocking call would stop the client's event loop")
        if self._closed is not None:
            raise self._closed
        if self.loop.is_closed():
            raise RuntimeError("Client closed")

    def call(self, operation: Coroutine[Any, Any, T]) -> T:
        try:
            self.check()
        except BaseException:
            operation.close()
            raise
        waiter: SyncWaiter[T] = SyncWaiter()
        try:
            self.loop.call_soon_threadsafe(self._start, operation, waiter)
        except RuntimeError:
            operation.close()
            raise RuntimeError("Client closed") from None
        return waiter.wait(self.loop)

    def _start(self, operation: Coroutine[Any, Any, T], waiter: SyncWaiter[T]) -> None:
        if self._closed is not None:
            operation.close()
            waiter.fail(self._closed)
            return

        def over(task: asyncio.Task[T]) -> None:
            if task.cancelled():
                waiter.fail(SystoleError("network", "Client closed before receiving a reply"))
            elif (error := task.exception()) is not None:
                waiter.fail(error)
            else:
                waiter.resolve(task.result())

        waiter.task = self.loop.create_task(operation)
        waiter.task.add_done_callback(over)


def _blocking(
    method: Callable[Concatenate[AsyncClient, P], Coroutine[Any, Any, T]],
) -> Callable[Concatenate[Client, P], T]:
    @wraps(method)
    def call(self: Client, /, *args: P.args, **kwargs: P.kwargs) -> T:
        return self._calls.call(method(self._client, *args, **kwargs))

    return call


class Client:
    """Share a client across threads. Close it after its workers stop."""

    def __init__(
        self,
        url: str | None = None,
        *,
        token: str | None = None,
        timeout: float = 10,
        retries: int = 3,
        validators: Mapping[str, Validator[object]] | None = None,
        tracing: Tracing | None = None,
    ):
        self._client = AsyncClient(
            url, token=token, timeout=timeout, retries=retries, validators=validators, tracing=tracing
        )
        self._loop = asyncio.new_event_loop()
        self._calls = SyncCalls(self._loop)
        self._shutdown = asyncio.Event()
        self._enqueue_queues: tuple[deque[SyncWaiter[Enqueued]], ...] = (deque(), deque())
        self._enqueue_wake = [False, False]
        self._client._batches[0]._drain_sync = lambda: self._drain_sync_queue(0)
        self._client._batches[1]._drain_sync = lambda: self._drain_sync_queue(1)
        self._thread = threading.Thread(target=self._serve, name="systole", daemon=True)
        self._thread.start()

    def _serve(self) -> None:
        # Runner cancels unfinished requests so their callers can leave other threads.
        with asyncio.Runner(loop_factory=lambda: self._loop) as runner:
            try:
                runner.run(self._shutdown.wait())
            finally:
                self._calls.close()
                runner.run(self._client.close())
                self._reject_pending_enqueues()

    def _reject_pending_enqueues(self) -> None:
        error = SystoleError("network", "Client closed before receiving a reply")
        for queue in self._enqueue_queues:
            while queue:
                queue.popleft().fail(error)

    def _drain_sync_queue(self, keyed: int) -> list[SyncWaiter[Enqueued]] | None:
        queue = self._enqueue_queues[keyed]
        if not queue:
            # A caller appends first and looks at the flag second, so look at the queue again after this.
            self._enqueue_wake[keyed] = False
            if not queue:
                return None
        return [queue.popleft() for _ in range(len(queue))]

    def enqueue(self, queue: str, payload: object = None, **options: Unpack[JobOptions]) -> Enqueued:
        """Add a job. Concurrent calls share requests and each gets its own answer.

        on_lost="hold" holds the job when its worker gets lost, for work that must not silently run
        twice. on_duplicate="replace" puts the new values into the job that has the unique_key, as long
        as no worker has had it. after keeps the job blocked until others are done. traceparent is the
        W3C trace context the job belongs to. With tracing it is set for you, and one that you give wins.
        These need server 0.3.
        """
        self._calls.check()
        body = self._client._job_for_enqueue(queue, payload, options)
        span = None
        if self._client._tracing is not None:
            span = self._client._tracing.add("one", [body], self._client._http.server)
            if span is not None:
                traceparent = span.traceparents[0]
                if traceparent is not None and body.get("traceparent") is None:
                    body["traceparent"] = traceparent
        try:
            waiter: SyncWaiter[Enqueued] = SyncWaiter(encode(body))
            keyed = 1 if body.get("unique_key") is not None else 0

            def wake() -> None:
                self._loop.call_soon_threadsafe(self._client._batches[keyed]._start, context=ContextVars())

            try:
                self._enqueue_queues[keyed].append(waiter)
                if not self._enqueue_wake[keyed]:
                    self._enqueue_wake[keyed] = True
                    wake()
            except RuntimeError:
                raise RuntimeError("Client closed") from None
            except BaseException:
                # The job may be in the queue already, and others may rely on this wake-up.
                with suppress(RuntimeError):
                    wake()
                raise
            answer = waiter.wait(self._loop, wake)
        except BaseException as error:
            if span is not None:
                span.failed(error)
            raise
        if span is not None:
            span.added([answer])
        return answer

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self) -> None:
        if self._calls.inherited:
            return
        if threading.current_thread() is self._thread:
            raise RuntimeError("Cannot close a client from its event loop")
        self._calls.close()
        try:
            self._loop.call_soon_threadsafe(self._shutdown.set)
        except RuntimeError:
            pass  # It has stopped already.
        self._thread.join()

    enqueue_many = _blocking(AsyncClient.enqueue_many)
    enqueue_many_then = _blocking(AsyncClient.enqueue_many_then)
    get_job = _blocking(AsyncClient.get_job)
    get_job_by_key = _blocking(AsyncClient.get_job_by_key)
    list_jobs = _blocking(AsyncClient.list_jobs)
    cancel = _blocking(AsyncClient.cancel)
    cancel_by_key = _blocking(AsyncClient.cancel_by_key)
    retry = _blocking(AsyncClient.retry)
    redact = _blocking(AsyncClient.redact)
    run_job = _blocking(AsyncClient.run_job)
    run_by_key = _blocking(AsyncClient.run_by_key)
    settle = _blocking(AsyncClient.settle)
    signal = _blocking(AsyncClient.signal)
    get_queue = _blocking(AsyncClient.get_queue)
    list_queues = _blocking(AsyncClient.list_queues)
    update_queue = _blocking(AsyncClient.update_queue)
    list_schedules = _blocking(AsyncClient.list_schedules)
    put_schedule = _blocking(AsyncClient.put_schedule)
    delete_schedule = _blocking(AsyncClient.delete_schedule)
    run_schedule = _blocking(AsyncClient.run_schedule)
