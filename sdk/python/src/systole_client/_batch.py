import asyncio
from collections import deque
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from typing import Generic, TypeVar

from ._http import Transport, backoff
from ._wire import enqueued, enqueued_many, fields, refusal, unexpected
from .errors import LeaseLostError, SystoleError
from .models import Enqueued

T = TypeVar("T")


@dataclass(slots=True)
class Item(Generic[T]):
    body: bytes
    future: asyncio.Future[T]
    over: Callable[[], bool]


def _body(items: list[Item[T]]) -> bytes:
    return b'{"jobs":[' + b",".join(item.body for item in items) + b"]}"


def _reject(items: Iterable[Item[T]], error: Exception) -> None:
    for item in items:
        if not item.future.done():
            item.future.set_exception(error)


class Batch(Generic[T]):
    """Take what is ready on the next loop turn, without a timer to fill a batch."""

    def __init__(self, send: Callable[[list[Item[T]]], Awaitable[None]], parallel: int):
        self.send = send
        self.parallel = parallel
        self.pending: deque[Item[T]] = deque()
        self.tasks: dict[asyncio.Task[None], list[Item[T]]] = {}
        self.closed = False
        self.scheduled = False

    def add(self, body: bytes, over: Callable[[], bool] = lambda: False) -> asyncio.Future[T]:
        """`over` says when a failed try was the last one."""
        if self.closed:
            raise RuntimeError("Client closed")
        loop = asyncio.get_running_loop()
        future: asyncio.Future[T] = loop.create_future()
        self.pending.append(Item(body, future, over))
        if not self.scheduled and len(self.tasks) < self.parallel:
            self.scheduled = True
            loop.call_soon(self._start)
        return future

    def _start(self) -> None:
        self.scheduled = False
        while self.pending and len(self.tasks) < self.parallel:
            size = 0
            batch: list[Item[T]] = []
            while self.pending and len(batch) < 1000:
                size += len(self.pending[0].body) + 1
                if batch and size > 8 * 1024 * 1024:
                    break
                item = self.pending.popleft()
                if not item.future.cancelled():
                    batch.append(item)
            if batch:
                task = asyncio.create_task(self._flush(batch))
                self.tasks[task] = batch
                task.add_done_callback(self._finished)

    def _finished(self, task: asyncio.Task[None]) -> None:
        del self.tasks[task]
        self._start()

    async def _flush(self, batch: list[Item[T]]) -> None:
        try:
            await self.send(batch)
        except asyncio.CancelledError:
            for item in batch:
                item.future.cancel()
            raise
        except Exception as exc:
            _reject(batch, exc)

    async def close(self) -> None:
        self.closed = True
        error = SystoleError("network", "Client closed before receiving a reply")
        _reject(self.pending, error)
        self.pending.clear()
        for task, batch in self.tasks.items():
            # A task cancelled before its first turn never reaches the cleanup in _flush.
            _reject(batch, error)
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)


def enqueuer(http: Transport, keyed: bool) -> Batch[Enqueued]:
    async def send(batch: list[Item[Enqueued]], answer_lost: bool = False) -> None:
        try:
            if len(batch) == 1:
                answer = await http.request("POST", "/v1/jobs", batch[0].body, repeatable=keyed)
                jobs = [enqueued(answer)]
            else:
                answer = await http.request("POST", "/v1/jobs/batch", _body(batch), repeatable=keyed)
                jobs = enqueued_many(answer, len(batch))
        except SystoleError as exc:
            exc._answer_lost |= answer_lost
            if len(batch) > 1 and exc.code in ("invalid", "too_large", "conflict"):
                # The server added none of them. Halve until the bad job is alone with its error. After
                # a lost answer the jobs have keys, or there would have been no second try. A conflict
                # means that too many jobs wait for one that is in some `after`.
                half = len(batch) // 2
                await send(batch[:half], exc.outcome_unknown)
                await send(batch[half:], exc.outcome_unknown)
                return
            _reject(batch, exc)
            return
        for item, job in zip(batch, jobs, strict=True):
            if not item.future.done():
                item.future.set_result(job)

    return Batch(send, 4)


def completer(http: Transport, timeout: float) -> Batch[None]:
    async def send(batch: list[Item[None]], unsure: bool = False) -> None:
        failures = 0
        while batch:
            try:
                answer = await http.request("POST", "/v1/complete", _body(batch), retries=0, timeout=timeout)
                results = answer.get("results")
                if not isinstance(results, list) or len(results) != len(batch):
                    raise unexpected("one result per completion")
                for value, item in zip(results, batch, strict=True):
                    if item.future.done():
                        continue
                    if fields(value).get("ok") is True:
                        item.future.set_result(None)
                    else:
                        error = refusal(value)
                        if unsure and error.code == "lease_lost":
                            item.future.set_result(None)
                        else:
                            item.future.set_exception(error)
                return
            except SystoleError as exc:
                if not exc.outcome_unknown and exc.code != "overloaded":
                    if len(batch) > 1 and exc.code in ("invalid", "too_large"):
                        half = len(batch) // 2
                        await send(batch[:half], unsure)
                        await send([item for item in batch[half:] if not item.future.done()], unsure)
                    else:
                        _reject(batch, exc)
                    return
                unsure |= exc.outcome_unknown
                _reject(
                    [item for item in batch if item.over()],
                    LeaseLostError("No answer about the result came before the lease ended"),
                )
                await asyncio.sleep(backoff(failures, 0.1, 2))
                failures += 1
                batch = [item for item in batch if not item.future.done()]

    return Batch(send, 1)
