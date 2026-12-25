from __future__ import annotations

import asyncio
import atexit
import inspect
import logging
import os
import queue
import random
import signal
import threading
import traceback
import uuid
import weakref
from collections.abc import Awaitable, Callable, Iterator, Sequence
from contextlib import ExitStack, contextmanager
from contextvars import Context as ContextVars, ContextVar, copy_context
from functools import partial
from types import FrameType
from typing import Any, Self, TypedDict, TypeVar, Unpack, cast

from . import _wire as wire
from ._batch import completer
from ._http import backoff
from ._run import AsyncContext, Context, Parked, Run
from .client import AsyncClient, Client
from .errors import (
    JobCancelledError,
    JobError,
    LeaseLostError,
    SwallowedParkError,
    SystoleError,
    WorkerStoppedError,
    asks_to_hold,
)
from .models import Claim, JobInfo

Handler = Callable[[Any, Context], object]
AsyncHandler = Callable[[Any, AsyncContext], Awaitable[object]]
H = TypeVar("H", bound=Handler | AsyncHandler)
F = TypeVar("F", bound=Handler)
_log = logging.getLogger(__name__)
_active_worker: ContextVar[AsyncWorker | None] = ContextVar("active_worker", default=None)
_stops: set[Callable[[], object]] = set()
_restore = ExitStack()


class WorkerOptions(TypedDict, total=False):
    concurrency: int
    lease_ms: int
    poll_interval_ms: int
    name: str
    on_error: Callable[[Exception, JobInfo | None], None]


def _after_fork() -> None:
    if not _stops:
        return
    _stops.clear()
    _restore.close()
    # asyncio.run handles Ctrl+C by cancelling the parent task. Its loop is gone in the child.
    handler = signal.getsignal(signal.SIGINT)
    if isinstance(handler, partial) and isinstance(getattr(handler.func, "__self__", None), asyncio.Runner):
        signal.signal(signal.SIGINT, signal.default_int_handler)


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_after_fork)


def _stop_all(signum: int, frame: FrameType | None) -> None:
    # A second signal belongs to the application, even if a handler is stuck.
    _restore.close()
    for stop in tuple(_stops):
        stop()


@contextmanager
def _signals(stop: Callable[[], object]) -> Iterator[None]:
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    _stops.add(stop)
    try:
        if len(_stops) == 1:
            for sig in (signal.SIGINT, signal.SIGTERM):
                old = signal.getsignal(sig)
                # A native handler has no Python value we could restore.
                if old is not None:
                    _restore.callback(signal.signal, sig, old)
                    signal.signal(sig, _stop_all)
        yield
    finally:
        _stops.discard(stop)
        if not _stops:
            _restore.close()


def _positive(value: int, name: str, minimum: int = 1, maximum: int = 3600000) -> int:
    if type(value) is not int or not minimum <= value <= maximum:
        raise ValueError(f"Expected {name} between {minimum} and {maximum}")
    return value


class AsyncWorker:
    def __init__(self, client: AsyncClient, queues: Sequence[str], **options: Unpack[WorkerOptions]):
        if isinstance(queues, str) or not 1 <= len(queues) <= 100:
            raise ValueError("Pass a list of 1 to 100 queues")
        self._queues = [wire.check_name(q) for q in queues]
        self.name = wire.check_name(options.get("name", "worker-" + uuid.uuid4().hex[:8]))
        self._concurrency = _positive(options.get("concurrency", 10), "concurrency")
        self._lease_ms = _positive(options.get("lease_ms", 30000), "lease_ms", 1000)
        self._poll = _positive(options.get("poll_interval_ms", 15000), "poll_interval_ms") / 1000
        self._on_error = options.get("on_error")
        self._blocking_callback = False
        self._reports: set[asyncio.Task[None]] = set()
        self._http = client._http
        self._validators = client._validators
        self._tracing = client._tracing
        self._handlers: dict[str, Handler | AsyncHandler] = {}
        self._handler_kind: dict[str, int] = {}  # 0=sync, 1=async, 2=unwrapped-async
        self._sync_work: queue.SimpleQueue[
            tuple[Run, Callable[[], object], ContextVars] | None
        ] = queue.SimpleQueue()
        self._sync_done: list[tuple[Run, object, BaseException | None]] = []
        self._sync_done_lock = threading.Lock()
        self._sync_done_wake = False
        self._sync_threads: list[threading.Thread] = []
        self._sync_idle = threading.Semaphore(0)
        self._sync_waiters: dict[Run, asyncio.Future[object]] = {}
        self._sync_atexit: Callable[[], None] | None = None
        self._exiting = False
        self._base_context: ContextVars = copy_context()
        self._sync_base_context: ContextVars = copy_context()
        self._claim_prefix = wire.encode({"queues": self._queues, "worker": self.name, "lease_ms": self._lease_ms})[:-1] + b',"limit":'
        self._refilling = False
        self._waiting = False
        self._last_claim = 0.0
        self._lease_timer: asyncio.TimerHandle | None = None
        self._lease_timer_at = float("inf")
        self._loop: asyncio.AbstractEventLoop | None = None
        self._completer = completer(self._http, min(10, self._lease_ms / 2000), self._refill)
        self._runs: dict[Run, asyncio.Task[None] | None] = {}
        self._runs_empty = asyncio.Event()
        self._runs_empty.set()
        self._stopping = asyncio.Event()
        self._wake = asyncio.Event()
        self._work = True
        self._claiming: asyncio.Task[None] | None = None
        self._stream: asyncio.Task[None] | None = None
        self._shutdown: asyncio.Task[None] | None = None
        self._failure: Exception | None = None

    def handler(self, name: str = "") -> Callable[[H], H]:
        """Register a handler by job name. Use no name for unnamed jobs."""

        def register(fn: H) -> H:
            if name in self._handlers:
                raise ValueError(f"A handler for {name!r} is already registered")
            self._handlers[name] = fn
            if inspect.iscoroutinefunction(fn) or inspect.iscoroutinefunction(getattr(fn, "__call__", None)):
                self._handler_kind[name] = 1
            elif inspect.iscoroutinefunction(inspect.unwrap(fn)):
                self._handler_kind[name] = 2
            else:
                self._handler_kind[name] = 0
            return fn

        return register

    @property
    def running(self) -> int:
        return len(self._runs)

    async def __aenter__(self) -> Self:
        return await self.start()

    async def __aexit__(self, *exc: object) -> None:
        await self.stop()

    async def start(self, *, _base_context: ContextVars | None = None) -> Self:
        if self._shutdown is not None:
            raise RuntimeError("A stopped worker cannot start again")
        if not self._claiming and not self._stopping.is_set():
            base = _base_context if _base_context is not None else copy_context()
            self._base_context = base
            sync_base = base.copy()
            sync_base.run(_active_worker.set, self)
            self._sync_base_context = sync_base
            self._stream = asyncio.create_task(self._supervise(self._listen))
            self._claiming = asyncio.create_task(self._supervise(self._claim_loop))
        return self

    async def _supervise(self, serve: Callable[[], Awaitable[None]]) -> None:
        try:
            await serve()
        except Exception as error:  # noqa: BLE001 - stop and propagate any failed loop to run()
            if self._failure is None:
                self._failure = error
                self._report(error)
                self._request_stop(0)

    async def run(self, *, _base_context: ContextVars | None = None) -> None:
        """Serve until stopped. In the main thread, SIGINT and SIGTERM request a clean stop."""
        loop = asyncio.get_running_loop()
        with _signals(lambda: loop.call_soon_threadsafe(self._stopping.set)):
            await self.start(_base_context=_base_context)
            try:
                await self._stopping.wait()
            finally:
                await self.stop()

    def _request_stop(self, timeout: float) -> asyncio.Task[None]:
        if self._shutdown is None:
            self._stopping.set()
            self._wake.set()
            self._shutdown = asyncio.create_task(self._drain(timeout))
        return self._shutdown

    async def stop(self, timeout: float = 25) -> None:
        shutdown = self._request_stop(timeout)
        # A handler requesting shutdown must return before the drain can finish.
        if _active_worker.get() is not self:
            await asyncio.shield(shutdown)
            if self._failure is not None:
                raise self._failure

    async def _drain(self, timeout: float) -> None:
        if self._stream:
            self._stream.cancel()
            await asyncio.gather(self._stream, return_exceptions=True)

        async def idle() -> None:
            if self._claiming:
                await self._claiming
            while self._runs:
                tasks = [t for t in self._runs.values() if t is not None]
                if tasks:
                    await asyncio.wait(tasks)
                elif self._runs:
                    self._runs_empty.clear()
                    if self._runs:
                        await self._runs_empty.wait()
            if self._reports:
                await asyncio.wait(self._reports)

        if self._waiting and self._claiming:
            await self._claiming
        done = asyncio.create_task(idle())
        finished, _ = await asyncio.wait([done], timeout=timeout)
        if not finished:
            for run in self._runs:
                run.interrupt(WorkerStoppedError("Worker stopping"))
            finished, _ = await asyncio.wait([done], timeout=1)
            if not finished:
                for run, task in list(self._runs.items()):
                    then = "be held" if run.goes_on else "resume"
                    reason = WorkerStoppedError(
                        f"Handler still running. The job will {then} when its lease ends."
                    )
                    self._report(reason, run.job)
                    run.close(reason)
                    if task is not None:
                        task.cancel()
                    else:
                        self._runs.pop(run, None)
                if not self._runs:
                    self._runs_empty.set()
                done.cancel()
        try:
            await done
        except asyncio.CancelledError:
            pass
        finally:
            self._clear_lease_timer()
            await self._completer.close()
            self._stop_sync_threads()

    def _report(self, error: Exception, job: JobInfo | None = None) -> None:
        if not self._on_error:
            about = f"Job {job.id}" if job else "Worker"
            _log.error("%s: %s", about, error, exc_info=error)
        elif self._blocking_callback:
            task = asyncio.create_task(asyncio.to_thread(self._notify, error, job))
            self._reports.add(task)
            task.add_done_callback(self._reports.discard)
        else:
            self._notify(error, job)

    def _notify(self, error: Exception, job: JobInfo | None) -> None:
        assert self._on_error
        token = _active_worker.set(self)
        try:
            self._on_error(error, job)
        except (Exception, SystemExit, KeyboardInterrupt, asyncio.CancelledError):
            _log.exception("The worker's error callback raised an exception")
        finally:
            _active_worker.reset(token)

    async def _listen(self) -> None:
        failures = 0
        loop = asyncio.get_running_loop()
        while not self._stopping.is_set():
            opened = None
            try:
                async for event, data in self._http.events(self._queues):
                    if event == "open":
                        opened = loop.time()
                    if event in ("open", "ready", "refresh"):
                        self._work = True
                        if len(self._runs) < self._concurrency:
                            self._wake.set()
                    elif event == "cancelled":
                        for run in self._runs:
                            if run.job.id == data.get("id"):
                                run.check()
            except SystoleError as error:
                if not failures:
                    self._report(error)
            if opened is not None and loop.time() - opened > 5:
                failures = 0
            await asyncio.sleep(backoff(failures, 0.25, 15))
            failures += 1

    def _arm_lease_timer(self, at: float) -> None:
        if at >= self._lease_timer_at or self._loop is None:
            return
        if self._lease_timer is not None:
            self._lease_timer.cancel()
        self._lease_timer_at = at
        self._lease_timer = self._loop.call_at(at, self._tick_leases)

    def _clear_lease_timer(self) -> None:
        if self._lease_timer is not None:
            self._lease_timer.cancel()
            self._lease_timer = None
            self._lease_timer_at = float("inf")

    def _tick_leases(self) -> None:
        self._lease_timer = None
        self._lease_timer_at = float("inf")
        assert self._loop is not None
        now = self._loop.time()
        earliest = float("inf")
        for run in list(self._runs):
            if run.next_tick <= now:
                run.on_timer(now)
            if run.next_tick < earliest:
                earliest = run.next_tick
        if earliest < float("inf"):
            self._arm_lease_timer(earliest)

    def _sync_worker_loop(self) -> None:
        work = self._sync_work
        lock = self._sync_done_lock
        idle = self._sync_idle
        loop = self._loop
        assert loop is not None
        while True:
            item = work.get()
            if item is None:
                return
            run, invoke, ctx_vars = item
            result: object = None
            error: BaseException | None = None
            try:
                result = ctx_vars.run(invoke)
            except BaseException as exc:  # noqa: BLE001 - hand off every handler exit cleanly
                error = exc
            with lock:
                self._sync_done.append((run, result, error))
                if not self._sync_done_wake:
                    self._sync_done_wake = True
                    try:
                        loop.call_soon_threadsafe(self._drain_sync_done, context=self._base_context.copy())
                    except RuntimeError:
                        pass
            idle.release()

    def _submit_sync(self, run: Run, invoke: Callable[[], object], ctx_vars: ContextVars) -> None:
        if self._exiting:
            return
        self._sync_work.put((run, invoke, ctx_vars))
        if not self._sync_idle.acquire(blocking=False) and len(self._sync_threads) < self._concurrency:
            if self._sync_atexit is None:
                ref = weakref.ref(self)

                def _on_exit() -> None:
                    worker = ref()
                    if worker is not None:
                        worker._exiting = True
                        worker._stop_sync_threads()

                self._sync_atexit = _on_exit
                atexit.register(_on_exit)
            t = threading.Thread(
                target=self._sync_worker_loop,
                name=f"systole-job-{len(self._sync_threads)}",
                daemon=True,
            )
            self._sync_threads.append(t)
            t.start()

    def _stop_sync_threads(self) -> None:
        if self._sync_atexit is not None:
            atexit.unregister(self._sync_atexit)
            self._sync_atexit = None
        for _ in self._sync_threads:
            self._sync_work.put(None)
        self._sync_threads.clear()
        self._sync_idle = threading.Semaphore(0)

    def _release_run(self, run: Run) -> None:
        run.close(LeaseLostError("The worker released the job"))
        self._runs.pop(run, None)
        if not self._runs:
            self._clear_lease_timer()
            self._runs_empty.set()
        if len(self._runs) < self._concurrency:
            self._wake.set()

    def _drain_sync_done(self) -> None:
        with self._sync_done_lock:
            self._sync_done_wake = False
            finished = self._sync_done
            if finished:
                self._sync_done = []
        assert self._loop is not None
        for run, result, error in finished:
            waiter = self._sync_waiters.pop(run, None)
            if waiter is not None:
                if not waiter.done():
                    if error is not None:
                        if isinstance(error, (StopIteration, SystemExit, KeyboardInterrupt)):
                            wrapped = RuntimeError(f"{type(error).__name__}: {error}")
                            wrapped.__cause__ = error
                            waiter.set_exception(wrapped)
                        else:
                            waiter.set_exception(error)
                    else:
                        waiter.set_result(result)
                continue
            if run not in self._runs:
                continue  # Abandoned when stop() timed out; already closed and reported.
            if (
                error is None
                and not inspect.isawaitable(result)
                and run._parking is None
                and run.ended is None
                and not run.goes_on
                and not run.expired
            ):
                run.settling = True
                try:
                    body = wire.encode({"id": run.job.id, "lease": run.job.lease, "result": result})
                except (ValueError, TypeError, RecursionError) as enc_err:
                    self._runs[run] = self._loop.create_task(self._finish_sync_result(run, None, enc_err, bad_result=True))
                    continue
                if len(body) <= 1024 * 1024:
                    self._complete_sync_fast(run, body)
                    continue
            self._runs[run] = self._loop.create_task(self._finish_sync_result(run, result, error))

    def _complete_sync_fast(self, run: Run, body: bytes) -> None:
        assert self._loop is not None

        def on_done(err: Exception | None) -> None:
            if err is None:
                run.outcome = "completed"
                self._release_run(run)
            else:
                # The batch request runs in an empty context, but `on_error` gets the one from `start()`.
                self._base_context.copy().run(on_failed, err)

        def on_failed(err: Exception) -> None:
            if isinstance(err, SystoleError) and err._bad_request:
                assert self._loop is not None
                self._runs[run] = self._loop.create_task(self._fail_bad_result(run, err))
            else:
                if not isinstance(err, (Parked, JobCancelledError)):
                    self._report(err, run.job)
                self._release_run(run)

        try:
            self._completer.add_callback(body, lambda: run.lapsed, on_done)
        except RuntimeError as err:
            self._report(err, run.job)
            self._release_run(run)

    async def _fail_bad_result(self, run: Run, error: Exception) -> None:
        try:
            self._report(error, run.job)
            await run.write("fail", error=f"Can't save result: {error}", retry=False)
            run.outcome, run.failure = "failed", error
        except (Parked, JobCancelledError):
            pass
        except Exception as exc:
            self._report(exc, run.job)
        finally:
            self._release_run(run)

    async def _finish_sync_result(
        self, run: Run, result: object, error: BaseException | None, *, bad_result: bool = False
    ) -> None:
        token = _active_worker.set(self)
        try:
            if bad_result and isinstance(error, Exception):
                self._report(error, run.job)
                await run.write("fail", error=f"Can't save result: {error}", retry=False)
                run.outcome, run.failure = "failed", error
                return
            await self._finish(run, precomputed=(result, error))
        except (Parked, JobCancelledError):
            pass
        except asyncio.CancelledError:
            if isinstance(run.ended, LeaseLostError):
                self._report(run.ended, run.job)
            elif run.ended is None:
                raise
        except Exception as exc:
            self._report(exc, run.job)
        except BaseExceptionGroup as group:
            _, rest = group.split(Parked)
            if rest is not None:
                if not isinstance(rest, Exception):
                    raise rest
                self._report(rest, run.job)
        finally:
            _active_worker.reset(token)
            if run.span is not None:
                cancelled = isinstance(run.ended, JobCancelledError)
                run.span.end(run.outcome or ("cancelled" if cancelled else "lease_lost"), run.failure)
            self._release_run(run)

    def _start_jobs(self, jobs: list[Claim], asked: float) -> None:
        assert self._loop is not None
        now = self._loop.time()
        stopping = self._stopping.is_set()
        for job in jobs:
            run = Run(self._http, job, self._lease_ms, asked, now, self._loop, self._arm_lease_timer)
            self._runs_empty.clear()
            fn = self._handlers.get(job.name)
            if (
                fn is not None
                and self._handler_kind.get(job.name, 0) == 0
                and self._tracing is None
                and not stopping
                and not run.expired
                and not self._validators
            ):
                self._runs[run] = None
                self._arm_lease_timer(run.next_tick)
                self._submit_sync(run, partial(cast(Handler, fn), job.payload, Context(run)), self._sync_base_context.copy())
            else:
                self._runs[run] = self._loop.create_task(self._execute(run), context=self._base_context.copy())
                self._arm_lease_timer(run.next_tick)

    def _refill(self, count: int) -> tuple[bytes, Callable[[list[Claim] | None, Exception | None], None]] | None:
        if self._refilling or count > 100 or not self._work or self._stopping.is_set() or self._loop is None:
            return None
        self._work = False
        self._refilling = True
        asked = self._loop.time()
        self._last_claim = asked
        claim_bytes = self._claim_prefix + f"{count}}}".encode("ascii")

        def receive(jobs: list[Claim] | None, error: Exception | None = None) -> None:
            self._refilling = False
            if error is not None:
                self._base_context.copy().run(self._report, error)
            if jobs is None or len(jobs) == count:
                self._work = True
            if jobs:
                self._start_jobs(jobs, asked)
            if len(self._runs) < self._concurrency or self._stopping.is_set():
                self._wake.set()

        return claim_bytes, receive

    async def _claim_loop(self) -> None:
        loop = asyncio.get_running_loop()
        self._loop = loop
        failures = 0
        wait_failures = 0
        reported_wait = False
        retry_wait_at = 0.0
        while not self._stopping.is_set():
            free = self._concurrency - self.running
            idle = not self._work and not self._runs and self._poll >= min(3.0, self._lease_ms / 4000)
            wait = idle and loop.time() >= retry_wait_at
            if free <= 0 or (not self._work and not wait):
                self._wake.clear()
                deadline: float | None = None
                if free > 0:
                    poll_at = self._last_claim + self._poll
                    deadline = min(poll_at, retry_wait_at) if idle else poll_at
                try:
                    async with asyncio.timeout_at(deadline):
                        await self._wake.wait()
                except TimeoutError:
                    self._work = True
                continue

            self._work = False
            limit = min(free, 100)
            body = self._claim_prefix + f"{limit}}}".encode("ascii")
            asked = loop.time()
            self._last_claim = asked
            path = "/v1/next" if wait else "/v1/claim"
            try:
                self._waiting = wait
                answer = await self._http.request(
                    "POST", path, body, retries=0, timeout=min(10, self._lease_ms / 1000)
                )
                jobs = wire.items(answer, "jobs", wire.claim)
                if len(jobs) > limit:
                    raise wire.unexpected("no more than the requested number of jobs")
                failures = 0
                if wait:
                    wait_failures = 0
                    reported_wait = False
                elif wait_failures == 2:
                    retry_wait_at = loop.time() + random.uniform(55.0, 65.0)
                    wait_failures = 0
                if jobs:
                    self._start_jobs(jobs, asked)
                if len(jobs) == limit:
                    self._work = True
            except SystoleError as error:
                if wait and self._stopping.is_set():
                    return
                if wait and (error.status == 404 or error.code == "overloaded"):
                    retry_wait_at = float("inf") if error.status == 404 else loop.time() + random.uniform(55.0, 65.0)
                    wait_failures = 0
                    continue
                if not failures and not (wait and reported_wait):
                    self._report(error)
                if wait:
                    reported_wait = True
                wait_failures = wait_failures + 1 if wait else 0
                self._work = True
                try:
                    async with asyncio.timeout(backoff(failures, 0.25, 15)):
                        await self._stopping.wait()
                except TimeoutError:
                    pass
                failures += 1
            finally:
                self._waiting = False

    async def _handle(self, run: Run) -> object:
        job = run.job
        fn = self._handlers.get(job.name)
        if fn is None:
            raise JobError(f"No handler for {job.name!r}")
        validator = self._validators.get(job.name)
        payload = wire.validate(validator, job.payload) if validator is not None else job.payload
        kind = self._handler_kind.get(job.name, 0)
        if kind == 1:
            return await cast(AsyncHandler, fn)(payload, AsyncContext(run))
        # A plain decorator can return a coroutine while hiding the async function.
        invoke: Callable[[], object]
        if kind == 2:
            invoke = partial(cast(AsyncHandler, fn), payload, AsyncContext(run))
        else:
            invoke = partial(cast(Handler, fn), payload, Context(run))
        waiter: asyncio.Future[object] = run.loop.create_future()
        self._sync_waiters[run] = waiter
        self._submit_sync(run, invoke, copy_context())
        result = await waiter
        if inspect.isawaitable(result):
            return await result
        return result

    async def _execute(self, run: Run) -> None:
        token = _active_worker.set(self)
        try:
            if self._stopping.is_set():
                await run.write("wait", timeout_ms=1)
                return
            if run.ended is not None or run.reason is not None or run.expired:
                try:
                    # The answer to the claim may have taken longer than the lease.
                    await run.confirm()
                except WorkerStoppedError:
                    await run.write("wait", timeout_ms=1)  # The handler never started.
                    return
            if self._tracing is not None:
                run.span = self._tracing.attempt(run.job, self.name, self._http.server)
            await self._finish(run)
        except (Parked, JobCancelledError):
            pass
        except asyncio.CancelledError:
            if isinstance(run.ended, LeaseLostError):
                self._report(run.ended, run.job)
            elif run.ended is None:
                raise
        except Exception as error:
            self._report(error, run.job)
        except BaseExceptionGroup as group:
            # TaskGroup wraps the internal exception that parks the job.
            _, rest = group.split(Parked)
            if rest is not None:
                if not isinstance(rest, Exception):
                    raise rest
                self._report(rest, run.job)
        finally:
            _active_worker.reset(token)
            if run.span is not None:
                cancelled = isinstance(run.ended, JobCancelledError)
                run.span.end(run.outcome or ("cancelled" if cancelled else "lease_lost"), run.failure)
            self._release_run(run)

    async def _finish(self, run: Run, precomputed: tuple[object, BaseException | None] | None = None) -> None:
        failure: Exception | None = None
        result: object = None
        try:
            if precomputed is not None:
                raw_result, raw_error = precomputed
                if raw_error is not None:
                    raise raw_error
                result = await raw_result if inspect.isawaitable(raw_result) else raw_result
            elif run.span is None:
                result = await self._handle(run)
            else:
                with run.span.active():
                    result = await self._handle(run)
        except (asyncio.CancelledError, SystemExit, KeyboardInterrupt, StopIteration) as cause:
            task = asyncio.current_task()
            if isinstance(cause, asyncio.CancelledError) and task and task.cancelling():
                raise
            failure = RuntimeError(f"Handler raised {type(cause).__name__}: {cause}")
            failure.__cause__ = cause
        except Exception as error:
            failure = error
        # Not later: a shutdown from here on didn't cause the error.
        told_to_stop = isinstance(run.reason, WorkerStoppedError)

        if run._parking is not None:
            async with run._parking:
                run.settling = True
        else:
            run.settling = True
        if isinstance(run.ended, Parked):
            raise SwallowedParkError("Handler continued after parking. Its result was ignored.") from failure
        hold = asks_to_hold(failure)
        try:
            run.ensure_lease()
        except (LeaseLostError, JobCancelledError):
            # Work that is done, or may be, is still sent when only our own clock ended the lease: the
            # server decides. Any other error may come from the lost lease itself.
            if not run.lapsed or (failure is not None and not hold):
                if failure is not None and hold:
                    # The one thing worth hearing about a job that is gone. Other errors mostly repeat why it is.
                    self._report(failure, run.job)
                raise
        if failure is not None:
            if (
                told_to_stop
                and not hold
                and not run.goes_on
                and (failure is run.reason or failure.__cause__ is run.reason)
            ):
                await run.write("wait", timeout_ms=1)
                run.outcome = "released"
                return
            if (
                isinstance(failure, JobError)
                and failure.retry_in_ms is not None
                and not wire.valid_duration(failure.retry_in_ms)
            ):
                invalid = JobError(
                    f"retry_in_ms must be an integer from 0 to {wire.MAX_DELAY_MS}", retry=False
                )
                invalid.__cause__ = failure
                failure = invalid
            retry = True
            options: dict[str, object] = {}
            if isinstance(failure, JobError):
                retry = failure.retry
                if retry and failure.retry_in_ms is not None:
                    options["retry_in_ms"] = failure.retry_in_ms
            elif isinstance(failure, SystoleError):
                retry = not failure._bad_request
            self._report(failure, run.job)
            run.failure = failure
            text = "".join(traceback.format_exception(failure))[-4000:]
            # Cut off in the middle. For a job that must not silently run twice, that is as good as lost.
            if hold or (told_to_stop and retry and run.goes_on):
                run.outcome = "held" if await run.hold(text) else "failed"
                return
            await run.write("fail", error=text, retry=retry, **options)
            run.outcome = "failed"
            return

        try:
            body = wire.encode({"id": run.job.id, "lease": run.job.lease, "result": result})
            # Only a body that is a little too large needs the size of the result alone.
            if len(body) > 1024 * 1024 and len(wire.encode(result)) > 1024 * 1024:
                raise ValueError("Result larger than 1 MiB")
            if run.goes_on:
                # Sent until the server answers, so it must not hold up the results of others.
                await run.write("complete", result=result)
                run.outcome = "completed"
                return
            run.completion = self._completer.add(body, lambda: run.lapsed)
            await run.completion
            run.outcome = "completed"
        except (ValueError, TypeError, RecursionError, SystoleError) as error:
            if isinstance(error, SystoleError) and not error._bad_request:
                raise
            self._report(error, run.job)
            await run.write("fail", error=f"Can't save result: {error}", retry=False)
            run.outcome, run.failure = "failed", error


class Worker:
    def __init__(self, client: Client, queues: Sequence[str], **options: Unpack[WorkerOptions]):
        self._calls = client._calls
        self._worker = AsyncWorker(client._client, queues, **options)
        self._worker._blocking_callback = True
        self.name = self._worker.name

    def handler(self, name: str = "") -> Callable[[F], F]:
        return self._worker.handler(name)

    @property
    def running(self) -> int:
        return self._worker.running

    def __enter__(self) -> Self:
        return self.start()

    def __exit__(self, *exc: object) -> None:
        self.stop()

    def start(self) -> Self:
        self._calls.call(self._worker.start(_base_context=copy_context()))
        return self

    def run(self) -> None:
        base = copy_context()
        with _signals(lambda: self._calls.loop.call_soon_threadsafe(self._worker._stopping.set)):
            self._calls.call(self._worker.run(_base_context=base))

    def stop(self, timeout: float = 25) -> None:
        self._calls.call(self._worker.stop(timeout))
