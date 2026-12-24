from __future__ import annotations

import asyncio
import threading
from collections.abc import Callable, Coroutine, Iterable, Mapping
from datetime import datetime
from functools import wraps
from typing import Any, Concatenate, ParamSpec, Self, TypeVar, Unpack
from urllib.parse import urlencode

from . import _wire as wire
from ._batch import enqueuer
from ._http import Transport
from ._wire import encode, segment
from .errors import SystoleError
from .models import (
    Enqueued,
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
    ):
        self._http = Transport(url, token, timeout, retries)
        self._batches = (enqueuer(self._http, False), enqueuer(self._http, True))
        self._validators = dict(validators or {})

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
        if isinstance(at := job.get("run_at"), datetime):
            body["run_at"] = int(at.timestamp() * 1000)
        validator = self._validators.get(job.get("name", ""))
        if validator is not None:
            # Check the same value the worker will see. Only the handler gets the transformed value.
            wire.validate(validator, wire.decode(encode(job.get("payload"))))
        return body

    async def enqueue(self, queue: str, payload: object = None, **options: Unpack[JobOptions]) -> Enqueued:
        """Add a job. Concurrent calls share requests and each gets its own answer."""
        body = self._job({"queue": queue, "payload": payload, **options})
        return await self._batches[body.get("unique_key") is not None].add(encode(body))

    async def enqueue_many(self, jobs: Iterable[NewJob]) -> list[Enqueued]:
        """Add up to 1,000 jobs atomically and return their ids in order."""
        bodies = [self._job(job) for job in jobs]
        if not bodies:
            return []
        if len(bodies) > 1000:
            raise ValueError("At most 1,000 jobs per batch")
        answer = await self._http.request(
            "POST",
            "/v1/jobs/batch",
            encode({"jobs": bodies}),
            repeatable=all(job.get("unique_key") is not None for job in bodies),
        )
        return wire.enqueued_many(answer, len(bodies))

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

    async def cancel(self, job_id: str) -> JobState:
        return wire.state(await self._http.request("POST", f"/v1/jobs/{segment(job_id)}/cancel"))

    async def retry(self, job_id: str) -> JobState:
        return wire.state(await self._http.request("POST", f"/v1/jobs/{segment(job_id)}/retry"))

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


def run_sync(loop: asyncio.AbstractEventLoop, operation: Coroutine[Any, Any, T]) -> T:
    if loop.is_closed():
        operation.close()
        raise RuntimeError("Client closed")
    try:
        current = asyncio.get_running_loop()
    except RuntimeError:
        current = None
    if current is loop:
        operation.close()
        raise RuntimeError("A blocking call would stop the client's event loop")
    return asyncio.run_coroutine_threadsafe(operation, loop).result()


def _blocking(
    method: Callable[Concatenate[AsyncClient, P], Coroutine[Any, Any, T]],
) -> Callable[Concatenate[Client, P], T]:
    @wraps(method)
    def call(self: Client, /, *args: P.args, **kwargs: P.kwargs) -> T:
        return run_sync(self._loop, method(self._client, *args, **kwargs))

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
    ):
        self._client = AsyncClient(url, token=token, timeout=timeout, retries=retries, validators=validators)
        self._loop = asyncio.new_event_loop()
        self._shutdown = asyncio.Event()
        self._thread = threading.Thread(target=self._serve, name="systole", daemon=True)
        self._thread.start()

    def _serve(self) -> None:
        # Runner cancels unfinished requests so their callers can leave other threads.
        with asyncio.Runner(loop_factory=lambda: self._loop) as runner:
            runner.run(self._shutdown.wait())

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self) -> None:
        if not self._loop.is_closed():
            try:
                run_sync(self._loop, self._client.close())
            finally:
                self._loop.call_soon_threadsafe(self._shutdown.set)
                self._thread.join()

    enqueue = _blocking(AsyncClient.enqueue)
    enqueue_many = _blocking(AsyncClient.enqueue_many)
    get_job = _blocking(AsyncClient.get_job)
    list_jobs = _blocking(AsyncClient.list_jobs)
    cancel = _blocking(AsyncClient.cancel)
    retry = _blocking(AsyncClient.retry)
    signal = _blocking(AsyncClient.signal)
    get_queue = _blocking(AsyncClient.get_queue)
    list_queues = _blocking(AsyncClient.list_queues)
    update_queue = _blocking(AsyncClient.update_queue)
    list_schedules = _blocking(AsyncClient.list_schedules)
    put_schedule = _blocking(AsyncClient.put_schedule)
    delete_schedule = _blocking(AsyncClient.delete_schedule)
    run_schedule = _blocking(AsyncClient.run_schedule)
