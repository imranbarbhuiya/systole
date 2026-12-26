import asyncio
import threading
from collections import deque
from collections.abc import Awaitable, Callable, Iterable
from contextvars import Context as ContextVars
from dataclasses import dataclass
from typing import Generic, TypeVar, cast

from ._http import Transport, backoff
from ._wire import claim, enqueued, enqueued_many, fields, items as wire_items, refusal, unexpected
from .errors import LeaseLostError, SystoleError
from .models import Claim, Enqueued

T = TypeVar("T")


def _never() -> bool:
    return False


_locks = threading.local()


class SyncWaiter(Generic[T]):
    """An answer that the loop gives to a caller in another thread.

    The caller waits on a lock that only the two of them know. The lock is reused for the thread's next
    call, but not if this wait was interrupted, because its release may still come. A signal handler that
    makes a call in the middle of a wait gets a lock of its own.
    """

    __slots__ = ("body", "done", "error", "lock", "result", "task")

    def __init__(self, body: bytes = b""):
        self.body = body
        lock: threading.Lock | None = getattr(_locks, "free", None)
        if lock is None:
            lock = threading.Lock()
            lock.acquire()
        else:
            _locks.free = None
        self.lock = lock
        self.task: asyncio.Task[T] | None = None
        self.done = False
        self.result: T | None = None
        self.error: BaseException | None = None

    def wait(self, loop: asyncio.AbstractEventLoop, wake: Callable[[], object] | None = None) -> T:
        """Every second it calls `wake`, in case another caller was interrupted before it woke the loop."""
        while not self.done:
            if self.lock.acquire(timeout=1) or self.done:
                continue
            if loop.is_closed():
                raise SystoleError("network", "Client closed before receiving a reply")
            if wake is not None:
                try:
                    wake()
                except RuntimeError:
                    pass  # Closed just now.
        _locks.free = self.lock
        if self.error is not None:
            raise self.error
        return cast(T, self.result)

    def resolve(self, value: T) -> None:
        if self.done:
            return
        self.result = value
        self.done = True
        try:
            self.lock.release()
        except RuntimeError:
            pass

    def fail(self, error: BaseException) -> None:
        if self.done:
            return
        self.error = error
        self.done = True
        try:
            self.lock.release()
        except RuntimeError:
            pass


@dataclass(slots=True)
class Item(Generic[T]):
    body: bytes
    future: asyncio.Future[T] | None
    over: Callable[[], bool]
    waiter: SyncWaiter[T] | None = None
    on_done: Callable[[Exception | None], None] | None = None
    done: bool = False


def _body(items: list[Item[T]], claim_body: bytes | None = None) -> bytes:
    joined = b",".join(item.body for item in items)
    if claim_body is not None:
        return b'{"jobs":[' + joined + b'],"claim":' + claim_body + b"}"
    return b'{"jobs":[' + joined + b"]}"


def _resolve(item: Item[T], value: T) -> None:
    if item.done:
        return
    item.done = True
    fut = item.future
    if fut is not None:
        if not fut.done():
            fut.set_result(value)
    elif item.waiter is not None:
        item.waiter.resolve(value)
    elif item.on_done is not None:
        item.on_done(None)


def _fail_one(item: Item[T], error: Exception) -> None:
    if item.done:
        return
    item.done = True
    fut = item.future
    if fut is not None:
        if not fut.done():
            fut.set_exception(error)
    elif item.waiter is not None:
        item.waiter.fail(error)
    elif item.on_done is not None:
        item.on_done(error)


def _reject(items: Iterable[Item[T]], error: Exception) -> None:
    for item in items:
        _fail_one(item, error)


class Batch(Generic[T]):
    """Take what is ready on the next loop turn, without a timer to fill a batch."""

    def __init__(
        self,
        send: Callable[[list[Item[T]]], Awaitable[None]],
        parallel: int,
        drain_sync: Callable[[], list[SyncWaiter[T]] | None] | None = None,
    ):
        self.send = send
        self.parallel = parallel
        self._drain_sync = drain_sync
        self.pending: deque[Item[T]] = deque()
        self.tasks: dict[asyncio.Task[None], list[Item[T]]] = {}
        self.closed = False
        self.scheduled = False

    def add(self, body: bytes, over: Callable[[], bool] = _never) -> asyncio.Future[T]:
        """`over` says when a failed try was the last one."""
        if self.closed:
            raise RuntimeError("Client closed")
        loop = asyncio.get_running_loop()
        future: asyncio.Future[T] = loop.create_future()
        self.pending.append(Item(body, future, over))
        if not self.scheduled and len(self.tasks) < self.parallel:
            self.scheduled = True
            loop.call_soon(self._start, context=ContextVars())
        return future

    def add_callback(self, body: bytes, over: Callable[[], bool], on_done: Callable[[Exception | None], None]) -> Item[T]:
        """Queue an item settled via callback without allocating an asyncio.Future."""
        if self.closed:
            raise RuntimeError("Client closed")
        item: Item[T] = Item(body, None, over, None, on_done)
        self.pending.append(item)
        if not self.scheduled and len(self.tasks) < self.parallel:
            self.scheduled = True
            asyncio.get_running_loop().call_soon(self._start, context=ContextVars())
        return item

    def _start(self) -> None:
        self.scheduled = False
        if self.closed:
            return
        while len(self.tasks) < self.parallel:
            if not self.pending:
                if self._drain_sync is None:
                    break
                waiters = self._drain_sync()
                if not waiters:
                    break
                append = self.pending.append
                for waiter in waiters:
                    append(Item(waiter.body, None, _never, waiter))
            size = 0
            batch: list[Item[T]] = []
            while self.pending and len(batch) < 1000:
                size += len(self.pending[0].body) + 1
                if batch and size > 8 * 1024 * 1024:
                    break
                item = self.pending.popleft()
                if item.done or (item.future is not None and item.future.cancelled()):
                    continue
                batch.append(item)
            if batch:
                task = asyncio.create_task(self._flush(batch), context=ContextVars())
                self.tasks[task] = batch
                task.add_done_callback(self._finished)

    def _finished(self, task: asyncio.Task[None]) -> None:
        del self.tasks[task]
        self._start()

    async def _flush(self, batch: list[Item[T]]) -> None:
        try:
            await self.send(batch)
        except asyncio.CancelledError:
            error = SystoleError("network", "Client closed before receiving a reply")
            for item in batch:
                if item.future is not None:
                    item.future.cancel()
                else:
                    _fail_one(item, error)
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
            if len(batch) > 1 and (exc._bad_request or exc.code in ("conflict", "forbidden")):
                # The server added none of them. Halve until the bad job is alone with its error. After
                # a lost answer the jobs have keys, or there would have been no second try. A conflict
                # means that too many jobs wait for one that is in some `after`; forbidden means the
                # token cannot add to one of the queues.
                half = len(batch) // 2
                await send(batch[:half], exc.outcome_unknown)
                await send(batch[half:], exc.outcome_unknown)
                return
            _reject(batch, exc)
            return
        for item, job in zip(batch, jobs, strict=True):
            _resolve(item, job)

    return Batch(send, 4)


RefillReceive = Callable[[list[Claim] | None, Exception | None], None]
RefillCallback = Callable[[int], tuple[bytes, RefillReceive] | None]


def completer(http: Transport, timeout: float, refill: RefillCallback | None = None) -> Batch[None]:
    supported = refill is not None

    async def send(batch: list[Item[None]], unsure: bool = False) -> None:
        nonlocal supported
        failures = 0
        while batch:
            next_refill = refill(len(batch)) if (supported and refill is not None and not unsure) else None
            try:
                if next_refill is not None:
                    claim_bytes, receive = next_refill
                    try:
                        answer = await http.request(
                            "POST", "/v1/complete", _body(batch, claim_bytes), retries=0, timeout=timeout
                        )
                    except SystoleError as exc:
                        receive(None, None)
                        if not exc._bad_request and exc.code != "forbidden":
                            raise
                        if exc.code == "invalid":
                            supported = False
                        next_refill = None
                        answer = await http.request("POST", "/v1/complete", _body(batch), retries=0, timeout=timeout)
                else:
                    answer = await http.request("POST", "/v1/complete", _body(batch), retries=0, timeout=timeout)
                results = answer.get("results")
                if not isinstance(results, list) or len(results) != len(batch):
                    raise unexpected("one result per completion")
                all_ok = True
                for value, item in zip(results, batch, strict=True):
                    if item.done or (item.future is not None and item.future.done()):
                        if fields(value).get("ok") is not True:
                            all_ok = False
                        continue
                    if fields(value).get("ok") is True:
                        _resolve(item, None)
                    else:
                        all_ok = False
                        error = refusal(value)
                        if unsure and error.code == "lease_lost":
                            _resolve(item, None)
                        else:
                            _fail_one(item, error)
                if next_refill is not None:
                    _, receive = next_refill
                    if "jobs" in answer and answer["jobs"] is not None:
                        try:
                            jobs = wire_items(answer, "jobs", claim)
                            if len(jobs) > len(batch) or not all_ok:
                                raise unexpected("a matching refill claim")
                        except SystoleError as refill_err:
                            receive(None, refill_err)
                        else:
                            receive(jobs, None)
                    else:
                        receive(None, None)
                return
            except SystoleError as exc:
                if next_refill is not None:
                    next_refill[1](None, None)
                if not exc.outcome_unknown and exc.code != "overloaded":
                    if len(batch) > 1 and exc._bad_request:
                        half = len(batch) // 2
                        await send(batch[:half], unsure)
                        await send([item for item in batch[half:] if not item.done and (item.future is None or not item.future.done())], unsure)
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
                batch = [item for item in batch if not item.done and (item.future is None or not item.future.done())]

    return Batch(send, 1)
