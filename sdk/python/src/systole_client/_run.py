from __future__ import annotations

import asyncio
import inspect
import threading
from collections.abc import Awaitable, Callable, Iterator
from contextlib import AbstractContextManager, contextmanager, nullcontext
from typing import Any, TypeVar, overload

from . import _wire as wire
from ._http import Transport, backoff
from ._tracing import AttemptSpan, Outcome
from .client import SyncCalls
from .errors import JobCancelledError, JobError, LeaseLostError, SystoleError
from .models import JSON, Claim, SignalResult, Validator

T = TypeVar("T")


def call_blocking(fn: Callable[[], T]) -> T:
    # A Future cannot carry StopIteration on Python 3.11. Exit exceptions can stop the loop.
    try:
        return fn()
    except (StopIteration, SystemExit, KeyboardInterrupt) as error:
        raise RuntimeError(f"{type(error).__name__}: {error}") from error


class Parked(BaseException):
    """Unwind a handler without being caught by except Exception."""


def _key(key: str) -> None:
    try:
        wire.check_name(key, 190)
    except ValueError as error:
        raise JobError(str(error), retry=False) from error
    if key.startswith("$"):
        raise JobError("Keys starting with $ are reserved", retry=False)


class Run:
    """Own one lease until the server takes it back or the local deadline passes."""

    # Python handles objects with more than 30 attributes slowly without this.
    __slots__ = (
        "http",
        "job",
        "_path",
        "lease_ms",
        "loop",
        "claimed_at",
        "received",
        "expires",
        "goes_on",
        "lapsed",
        "quieting",
        "sending",
        "_silent",
        "_steps",
        "_unsaved",
        "_signals",
        "_used",
        "_running",
        "_parking",
        "settling",
        "ended",
        "reason",
        "_interrupted",
        "thread_event",
        "calls",
        "_thread_calls",
        "_beat",
        "next_tick",
        "_on_schedule",
        "completion",
        "span",
        "outcome",
        "failure",
    )

    def __init__(
        self,
        http: Transport,
        job: Claim,
        lease_ms: int,
        asked: float,
        now: float,
        loop: asyncio.AbstractEventLoop,
        on_schedule: Callable[[float], None],
    ):
        self.http = http
        self.job = job
        self._path: str | None = None
        self.lease_ms = lease_ms
        self.loop = loop
        self.claimed_at = job.lease_until - lease_ms
        self.received = now
        self.expires = asked + lease_ms / 1000
        # The server holds this job when the lease ends, and still takes calls with the lease after that.
        self.goes_on = job.on_lost == "hold"
        self.lapsed = False  # Ended only by our own clock, so the server may still count the lease.
        self.quieting = False
        self.sending = 0
        self._silent: asyncio.Event | None = None
        self._steps: dict[str, JSON] | None = {step.key: step.result for step in job.steps} if job.steps else None
        self._unsaved: dict[str, bytes] | None = None
        self._signals: dict[str, JSON] | None = (
            {signal.name: signal.payload for signal in job.signals} if job.signals else None
        )
        self._used: set[str] | None = None
        self._running: set[str] | None = None
        self._parking: asyncio.Lock | None = None
        self.settling = False
        self.ended: BaseException | None = None
        self.reason: BaseException | None = None
        self._interrupted: asyncio.Event | None = None
        self.thread_event: threading.Event | None = None
        self.calls: SyncCalls | None = None
        self._thread_calls: set[asyncio.Task[object]] | None = None
        self._beat: asyncio.Task[None] | None = None
        self._on_schedule = on_schedule
        self.next_tick = asked + lease_ms / 3000
        self.completion: asyncio.Future[None] | None = None
        self.span: AttemptSpan | None = None
        self.outcome: Outcome | None = None  # Once the server knows it, or the job is parked.
        self.failure: BaseException | None = None

    @property
    def path(self) -> str:
        if self._path is None:
            self._path = f"/v1/jobs/{wire.segment(self.job.id)}/"
        return self._path

    @property
    def interrupted(self) -> asyncio.Event:
        if self._interrupted is None:
            self._interrupted = asyncio.Event()
            if self.reason is not None:
                self._interrupted.set()
        return self._interrupted

    @property
    def parking(self) -> asyncio.Lock:
        if self._parking is None:
            self._parking = asyncio.Lock()
        return self._parking

    @property
    def steps(self) -> dict[str, JSON]:
        if self._steps is None:
            self._steps = {}
        return self._steps

    @property
    def unsaved(self) -> dict[str, bytes]:
        if self._unsaved is None:
            self._unsaved = {}
        return self._unsaved

    @property
    def signals(self) -> dict[str, JSON]:
        if self._signals is None:
            self._signals = {}
        return self._signals

    @property
    def thread_calls(self) -> set[asyncio.Task[object]]:
        if self._thread_calls is None:
            self._thread_calls = set()
        return self._thread_calls

    def interrupt(self, reason: BaseException) -> None:
        if self.reason is None:
            self.reason = reason
            if self._interrupted is not None:
                self._interrupted.set()
            if self.span is not None:
                self.span.stopped = reason
            if self.thread_event is not None:
                self.thread_event.set()

    def close(self, reason: BaseException) -> None:
        if self.ended is None:
            self.ended = reason
            self.next_tick = float("inf")
            self.interrupt(reason)
            if self._beat is not None and self._beat is not asyncio.current_task(self.loop):
                self._beat.cancel()
            if self.completion is not None and not self.lapsed:
                self.completion.cancel()
            # A thread blocked on the loop must be released before the client closes.
            if self.calls is not None:
                self.calls.close(reason)
            if self._thread_calls:
                current = asyncio.current_task(self.loop)
                for task in self._thread_calls:
                    if task is not current:
                        task.cancel()

    @property
    def expired(self) -> bool:
        """Is the lease over by our own clock?"""
        return self.loop.time() >= self.expires

    def _schedule(self, beat_delay: float | None = None) -> None:
        if self.ended is not None:
            self.next_tick = float("inf")
            return
        beat_at = float("inf") if (self.quieting or beat_delay is None) else self.loop.time() + beat_delay
        end_at = float("inf") if self.goes_on else self.expires
        at = beat_at if beat_at < end_at else end_at
        self.next_tick = at
        if at < float("inf"):
            self._on_schedule(at)

    def on_timer(self, now: float) -> None:
        if self.ended is not None:
            self.next_tick = float("inf")
            return
        if now >= self.expires and not self.goes_on:
            self._expire()
            return
        if self.quieting:
            self._schedule(None)
        else:
            self.check()

    def _expire(self) -> None:
        if not self.expired:
            self._schedule(None)
        elif self.ended is None and not self.goes_on:
            self.lapsed = True
            self.close(LeaseLostError("No heartbeat was confirmed before the lease ended"))

    def ensure_lease(self) -> None:
        if self.ended is None and self.expired:
            self._expire()
        if self.ended is not None:
            raise self.ended

    async def confirm(self) -> None:
        """Wait until the server confirms a lease that is over by our own clock.

        Work that already runs may go on, but a person may have given the job to another worker. So
        nothing new starts before that.
        """
        while True:
            self.ensure_lease()
            if self.reason:
                raise self.reason
            if not self.expired:
                return
            self.check()
            if self._beat:
                await asyncio.wait([self._beat])
            if self.expired:
                try:
                    async with asyncio.timeout(self.lease_ms / 10000):
                        await self.interrupted.wait()
                except TimeoutError:
                    pass

    async def _send(self, *args: Any, **options: Any) -> dict[str, JSON]:
        """Make a request that uses the lease."""
        self.sending += 1
        try:
            return await self.http.request(*args, retries=0, **options)
        finally:
            self.sending -= 1
            if not self.sending and self._silent is not None:
                self._silent.set()

    async def _quiet(self) -> None:
        """Stop the heartbeats and wait for every request that is out.

        Holding a job ends its lease, so nothing may come after it: the result of a step, for one, would
        be lost.
        """
        self.quieting = True
        self._schedule(None)
        while self.sending:
            if self._silent is None:
                self._silent = asyncio.Event()
            self._silent.clear()
            await self._silent.wait()

    async def hold(self, error: str) -> bool:
        """Leave the job for a person, because nobody knows whether its work happened.

        False if the server can't, and the job failed instead.
        """
        await self._quiet()
        try:
            await self.write("fail", error=error, hold=True)
            return True
        except SystoleError as refusal:
            if refusal.code != "invalid":
                raise
            note = "\n(Failed for good, because this server can't hold jobs)"
            await self.write("fail", error=error + note, retry=False)
            return False

    def check(self) -> None:
        if not self.ended and not self.quieting:
            self._schedule(None)
            if not self._beat or self._beat.done():
                self._beat = self.loop.create_task(self._heartbeat())

    async def _heartbeat(self, progress: int | None = None) -> None:
        if self.ended or self.quieting:
            return
        if self.expired and not self.goes_on:
            self._expire()
            return
        body = {"lease": self.job.lease, "lease_ms": self.lease_ms}
        if progress is not None:
            body["progress"] = progress
        asked = self.loop.time()
        delay = self.lease_ms / 3000
        try:
            answer = await self._send("POST", self.path + "heartbeat", wire.encode(body), timeout=delay, priority=True)
            if wire.read(answer, "cancelled", bool):
                self.close(JobCancelledError("The job was cancelled"))
            elif not self.ended and (self.goes_on or not self.expired):
                self.expires = max(self.expires, asked + self.lease_ms / 1000)
        except SystoleError as error:
            if error.code in ("lease_lost", "not_found"):
                # The final write may have won the race with this heartbeat.
                if not self.settling and not (self._parking is not None and self._parking.locked()):
                    self.close(LeaseLostError("The server took back the lease"))
            elif progress is not None and not (error.outcome_unknown or error.code == "overloaded"):
                raise
            delay = self.lease_ms / 10000
        if progress is None and not self.ended and not self.quieting:
            self._schedule(delay)

    async def progress(self, value: int) -> None:
        if type(value) is not int or not 0 <= value <= 100:
            raise ValueError("Progress must be an integer from 0 to 100")
        if self.quieting:
            raise LeaseLostError("The handler is already over")
        await self._heartbeat(value)
        self.ensure_lease()

    async def write(self, action: str, **values: object) -> dict[str, JSON]:
        """A lease fences retries. Stop at its deadline even during an outage.

        How the job ended is tried once to its end even after that. The server may still count the lease,
        and would otherwise not learn what happened.
        """
        if action == "fail" and isinstance(text := values.get("error"), str):
            values["error"] = text.encode(errors="backslashreplace").decode()
        return await self._write(action, wire.encode({"lease": self.job.lease, **values}))

    async def _write(self, action: str, body: bytes) -> dict[str, JSON]:
        step = action.startswith("steps/")
        last = action in ("complete", "fail")
        unsure = False
        failures = 0
        while True:
            if not (last and failures == 0 and (self.ended is None or self.lapsed)):
                self.ensure_lease()
            if self.quieting and not last:
                raise LeaseLostError("The handler is already over")
            timeout = min(self.http.timeout, self.lease_ms / 2000)
            if not last and not self.goes_on:
                timeout = min(timeout, max(0.001, self.expires - self.loop.time()))
            try:
                answer = await self._send(
                    "PUT" if step else "POST", self.path + action, body, timeout=timeout
                )
                if step:
                    if "result" not in answer:
                        raise wire.unexpected("a saved result")
                else:
                    wire.state(answer)
                return answer
            except SystoleError as error:
                if error.code == "lease_lost" and unsure and not step:
                    # A successful wait or fail ends the lease. A lost reply can hide that success.
                    if not last:
                        self.ensure_lease()
                    return {}
                if error.code in ("lease_lost", "not_found"):
                    if not self.ended and step:
                        await self._heartbeat()
                    self.close(LeaseLostError("The write was refused because the lease ended"))
                    self.ensure_lease()
                if not (error.outcome_unknown or error.code == "overloaded"):
                    raise
                unsure |= error.outcome_unknown
                await asyncio.sleep(min(backoff(failures), self.lease_ms / 4000))
                failures += 1

    def _use(self, key: str) -> None:
        if self._used is None:
            self._used = set()
        if key in self._used:
            raise JobError(f"Key {key!r} used twice. Give each step and sleep its own key.", retry=False)
        self._used.add(key)

    @contextmanager
    def step(self, key: str) -> Iterator[None]:
        _key(key)
        if self.expired and not self.goes_on:
            raise LeaseLostError("The lease expired before starting this step")
        if self.reason:
            raise self.reason
        if (self._parking is not None and self._parking.locked()) or self.settling:
            raise JobError("Can't start a step while the job is parking or finishing", retry=False)
        self._use(key)
        if self._running is None:
            self._running = set()
        self._running.add(key)
        try:
            yield
        except BaseException:
            assert self._used is not None
            self._used.remove(key)
            raise
        finally:
            self._running.remove(key)

    def step_span(self, key: str) -> AbstractContextManager[None]:
        return nullcontext() if self.span is None else self.span.step(key)

    def remember(self, key: str, result: object) -> None:
        # A cancelled save can be tried again with the same bytes, without repeating the work.
        try:
            self.unsaved[key] = wire.encode({"lease": self.job.lease, "result": result})
        except (TypeError, ValueError, RecursionError) as error:
            raise JobError(f"Can't save step {key!r}: {error}", retry=False) from error

    async def save(self, key: str) -> JSON:
        try:
            answer = await self._write("steps/" + wire.segment(key), self.unsaved[key])
        except SystoleError as error:
            if error._bad_request:
                del self.unsaved[key]  # Never saved as it is. Other work may have a result that fits.
            raise
        self.ensure_lease()
        self.steps[key] = answer["result"]
        del self.unsaved[key]
        return self.steps[key]

    def _now(self) -> int:
        return self.claimed_at + int((self.loop.time() - self.received) * 1000)

    async def wait(self, key: str, ms: int, *, signal: bool) -> SignalResult[JSON]:
        _key(key)
        if not wire.valid_duration(ms):
            raise JobError(f"Expected a wait of 0 to {wire.MAX_DELAY_MS} milliseconds", retry=False)
        async with self.parking:
            self.ensure_lease()
            if self.reason:
                raise self.reason
            if self._running or self.settling:
                raise JobError("Can't park during a step or after returning", retry=False)
            marker = f"$timeout:{key}"
            if signal:
                if self._steps is not None and marker in self._steps:
                    return SignalResult(True)
                if self._signals is not None and key in self._signals:
                    return SignalResult(False, self._signals[key])
                deadline_key = f"$wait:{key}"
            else:
                deadline_key = f"$sleep:{key}"
                self._use(deadline_key)

            if deadline_key not in self.steps:
                if deadline_key not in self.unsaved:
                    self.remember(deadline_key, self._now() + ms)
                try:
                    await self.save(deadline_key)
                except BaseException:
                    if self._used is not None:
                        self._used.discard(deadline_key)  # The handler may ask again.
                    raise
            deadline = self.steps[deadline_key]
            if type(deadline) is not int:
                raise JobError(f"Invalid saved deadline for {key}", retry=False)
            left = deadline - self._now()
            if signal:
                # Only the claim tells us whether a signal was missing at the deadline.
                if self.claimed_at >= deadline:
                    self.remember(marker, True)
                    await self.save(marker)
                    return SignalResult(True)
                await self.write("wait", signal=key, timeout_ms=max(1, left))
            elif left > 0:
                await self.write("wait", timeout_ms=left)
            else:
                return SignalResult(False)
            self.outcome = "waiting" if signal else "sleeping"
            parked = Parked()
            self.close(parked)
            raise parked


class _Context:
    def __init__(self, run: Run):
        self._run = run
        job = run.job
        self.id = job.id
        self.queue = job.queue
        self.name = job.name
        self.group = job.group
        self.attempt = job.attempt
        self.max_attempts = job.max_attempts
        #: The jobs that this one waited for, with how each ended. None without any.
        self.after = job.after
        #: What happens to the job when its worker is lost: "hold" keeps it for a person instead of running
        #: it again. None before server 0.3.
        self.on_lost = job.on_lost
        #: The W3C trace context the job was added with.
        self.traceparent = job.traceparent

    @property
    def cancelled(self) -> bool:
        return self._run.reason is not None

    @property
    def reason(self) -> BaseException | None:
        return self._run.reason

    def check_cancelled(self) -> None:
        if self.reason is not None:
            raise self.reason


class AsyncContext(_Context):
    async def wait_cancelled(self) -> None:
        await self._run.interrupted.wait()

    async def progress(self, value: int) -> None:
        await self._run.progress(value)

    async def step(self, key: str, fn: Callable[[], object]) -> JSON:
        if self._run.goes_on:
            await self._run.confirm()
        with self._run.step(key):
            if key in self._run.steps:
                return self._run.steps[key]
            if key not in self._run.unsaved:
                with self._run.step_span(key):
                    value = (
                        fn()
                        if inspect.iscoroutinefunction(fn)
                        else await asyncio.to_thread(call_blocking, fn)
                    )
                    if inspect.isawaitable(value):
                        value = await value
                self._run.remember(key, value)
            return await self._run.save(key)

    async def sleep(self, key: str, ms: int) -> None:
        await self._run.wait(key, ms, signal=False)

    @overload
    async def wait_for_signal(self, name: str, timeout_ms: int) -> SignalResult[JSON]: ...
    @overload
    async def wait_for_signal(
        self, name: str, timeout_ms: int, *, validator: Validator[T]
    ) -> SignalResult[T]: ...

    async def wait_for_signal(
        self, name: str, timeout_ms: int, *, validator: Validator[T] | None = None
    ) -> SignalResult[JSON] | SignalResult[T]:
        value = await self._run.wait(name, timeout_ms, signal=True)
        if validator is not None and not value.timed_out:
            result: SignalResult[T] = SignalResult(False, wire.validate(validator, value.payload))
            return result
        return value


class Context(_Context):
    def __init__(self, run: Run):
        super().__init__(run)
        self._async = AsyncContext(run)
        self._calls = run.calls = SyncCalls(run.loop)
        self._event = run.thread_event = threading.Event()
        if self.cancelled:
            self._event.set()

    def _call(self, operation: Callable[[], Awaitable[T]]) -> T:
        run = self._run

        async def invoke() -> T:
            run.ensure_lease()
            task = asyncio.current_task()
            assert task is not None
            run.thread_calls.add(task)
            try:
                return await operation()
            except asyncio.CancelledError:
                run.ensure_lease()
                raise
            finally:
                run.thread_calls.remove(task)

        if run.ended is not None:
            raise run.ended
        return self._calls.call(invoke())

    def wait_cancelled(self, timeout: float | None = None) -> bool:
        return self._event.wait(timeout)

    def progress(self, value: int) -> None:
        self._call(lambda: self._run.progress(value))

    def step(self, key: str, fn: Callable[[], object]) -> JSON:
        if self._run.goes_on and self._run.expired:
            self._call(self._run.confirm)
        with self._run.step(key):
            if key in self._run.steps:
                return self._run.steps[key]
            if key not in self._run.unsaved:
                with self._run.step_span(key):
                    value = fn()
                self._run.remember(key, value)
            return self._call(lambda: self._run.save(key))

    def sleep(self, key: str, ms: int) -> None:
        self._call(lambda: self._async.sleep(key, ms))

    @overload
    def wait_for_signal(self, name: str, timeout_ms: int) -> SignalResult[JSON]: ...
    @overload
    def wait_for_signal(self, name: str, timeout_ms: int, *, validator: Validator[T]) -> SignalResult[T]: ...

    def wait_for_signal(
        self, name: str, timeout_ms: int, *, validator: Validator[T] | None = None
    ) -> SignalResult[JSON] | SignalResult[T]:
        if validator is not None:
            return self._call(lambda: self._async.wait_for_signal(name, timeout_ms, validator=validator))
        return self._call(lambda: self._async.wait_for_signal(name, timeout_ms))
