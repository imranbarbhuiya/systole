from __future__ import annotations

import asyncio
import inspect
import threading
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from typing import TypeVar, overload

from . import _wire as wire
from ._http import Transport, backoff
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

    def __init__(self, http: Transport, job: Claim, lease_ms: int, asked: float):
        self.http = http
        self.job = job
        self.path = f"/v1/jobs/{wire.segment(job.id)}/"
        self.lease_ms = lease_ms
        self.loop = asyncio.get_running_loop()
        self.claimed_at = job.lease_until - lease_ms
        self.received = self.loop.time()
        self.expires = asked + lease_ms / 1000
        self.steps = {step.key: step.result for step in job.steps}
        self.unsaved: dict[str, bytes] = {}
        self.signals = {signal.name: signal.payload for signal in job.signals}
        self.used: set[str] = set()
        self.running: set[str] = set()
        self.parking = asyncio.Lock()
        self.settling = False
        self.ended: BaseException | None = None
        self.reason: BaseException | None = None
        self.interrupted = asyncio.Event()
        self.thread_event: threading.Event | None = None
        self.calls: SyncCalls | None = None
        self.thread_calls: set[asyncio.Task[object]] = set()
        self._beat: asyncio.Task[None] | None = None
        self._timer = self.loop.call_at(asked + lease_ms / 3000, self.check)
        self._deadline = self.loop.call_at(self.expires, self._expire)
        self.completion: asyncio.Future[None] | None = None

    def interrupt(self, reason: BaseException) -> None:
        if self.reason is None:
            self.reason = reason
            self.interrupted.set()
            if self.thread_event is not None:
                self.thread_event.set()

    def close(self, reason: BaseException) -> None:
        if self.ended is None:
            self.ended = reason
            self.interrupt(reason)
            self._timer.cancel()
            self._deadline.cancel()
            if self._beat and self._beat is not asyncio.current_task(self.loop):
                self._beat.cancel()
            if self.completion:
                self.completion.cancel()
            # A thread blocked on the loop must be released before the client closes.
            if self.calls:
                self.calls.close()
            for task in self.thread_calls:
                if task is not asyncio.current_task(self.loop):
                    task.cancel()

    def _expire(self) -> None:
        if self.loop.time() >= self.expires:
            self.close(LeaseLostError("No heartbeat was confirmed before the lease ended"))
        else:
            self._deadline = self.loop.call_at(self.expires, self._expire)

    def ensure_lease(self) -> None:
        if self.ended is None and self.loop.time() >= self.expires:
            self._expire()
        if self.ended is not None:
            raise self.ended

    def check(self) -> None:
        if not self.ended and (not self._beat or self._beat.done()):
            self._timer.cancel()
            self._beat = self.loop.create_task(self._heartbeat())

    async def _heartbeat(self, progress: int | None = None) -> None:
        if self.ended:
            return
        if self.loop.time() >= self.expires:
            self._expire()
            return
        body = {"lease": self.job.lease, "lease_ms": self.lease_ms}
        if progress is not None:
            body["progress"] = progress
        asked = self.loop.time()
        delay = self.lease_ms / 3000
        try:
            answer = await self.http.request(
                "POST", self.path + "heartbeat", wire.encode(body), retries=0, timeout=delay
            )
            if wire.read(answer, "cancelled", bool):
                self.close(JobCancelledError("The job was cancelled"))
            elif not self.ended and self.loop.time() < self.expires:
                self.expires = max(self.expires, asked + self.lease_ms / 1000)
        except SystoleError as error:
            if error.code in ("lease_lost", "not_found"):
                # The final write may have won the race with this heartbeat.
                if not self.settling and not self.parking.locked():
                    self.close(LeaseLostError("The server took back the lease"))
            elif progress is not None and not (error.outcome_unknown or error.code == "overloaded"):
                raise
            delay = self.lease_ms / 10000
        if progress is None and not self.ended:
            self._timer = self.loop.call_later(delay, self.check)

    async def progress(self, value: int) -> None:
        if type(value) is not int or not 0 <= value <= 100:
            raise ValueError("Progress must be an integer from 0 to 100")
        await self._heartbeat(value)
        self.ensure_lease()

    async def write(self, action: str, **values: object) -> dict[str, JSON]:
        """A lease fences retries. Stop at its deadline even during an outage."""
        if action == "fail" and isinstance(text := values.get("error"), str):
            values["error"] = text.encode(errors="backslashreplace").decode()
        return await self._write(action, wire.encode({"lease": self.job.lease, **values}))

    async def _write(self, action: str, body: bytes) -> dict[str, JSON]:
        step = action.startswith("steps/")
        unsure = False
        failures = 0
        while True:
            self.ensure_lease()
            try:
                answer = await self.http.request(
                    "PUT" if step else "POST",
                    self.path + action,
                    body,
                    retries=0,
                    timeout=min(
                        self.http.timeout, self.lease_ms / 2000, max(0.001, self.expires - self.loop.time())
                    ),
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
        if key in self.used:
            raise JobError(f"Key {key!r} used twice. Give each step and sleep its own key.", retry=False)
        self.used.add(key)

    @contextmanager
    def step(self, key: str) -> Iterator[None]:
        _key(key)
        if self.loop.time() >= self.expires:
            raise LeaseLostError("The lease expired before starting this step")
        if self.reason:
            raise self.reason
        if self.parking.locked() or self.settling:
            raise JobError("Can't start a step while the job is parking or finishing", retry=False)
        self._use(key)
        self.running.add(key)
        try:
            yield
        except BaseException:
            self.used.remove(key)
            raise
        finally:
            self.running.remove(key)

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
            if error.code in ("invalid", "too_large"):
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
            if self.running or self.settling:
                raise JobError("Can't park during a step or after returning", retry=False)
            marker = f"$timeout:{key}"
            if signal:
                if marker in self.steps:
                    return SignalResult(True)
                if key in self.signals:
                    return SignalResult(False, self.signals[key])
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
                    self.used.discard(deadline_key)  # The handler may ask again.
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
        with self._run.step(key):
            if key in self._run.steps:
                return self._run.steps[key]
            if key not in self._run.unsaved:
                value = (
                    fn() if inspect.iscoroutinefunction(fn) else await asyncio.to_thread(call_blocking, fn)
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
        with self._run.step(key):
            if key in self._run.steps:
                return self._run.steps[key]
            if key not in self._run.unsaved:
                self._run.remember(key, fn())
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
