import asyncio
import functools
import gc
import json
import os
import random
import signal
import sys
import threading
import time
import unittest
import warnings
from collections import Counter
from collections.abc import Awaitable
from concurrent.futures import CancelledError as FutureCancelled
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from unittest.mock import patch

from aiohttp import ClientSession, web
from aiohttp.test_utils import TestServer

from systole_client import (
    AsyncClient,
    AsyncContext,
    AsyncWorker,
    Client,
    Context,
    JobError,
    JobInfo,
    LeaseLostError,
    Worker,
)
from systole_client.client import SyncCalls
from systole_client.worker import _signals
from tests.server import TOKEN, server
from tests.test_server import BINARY, until


class Shutdown(unittest.TestCase):
    def test_close_rejects_calls_before_the_loop_exits(self) -> None:
        client = Client()
        closing = threading.Event()
        release = threading.Event()
        errors: list[Exception] = []
        close = client._loop.close

        def hold_close() -> None:
            closing.set()
            release.wait(5)
            close()

        def read() -> None:
            try:
                client.list_queues()
            except RuntimeError as exc:
                errors.append(exc)

        with patch.object(client._loop, "close", hold_close):
            closer = threading.Thread(target=client.close, daemon=True)
            closer.start()
            try:
                self.assertTrue(closing.wait(5))
                reader = threading.Thread(target=read, daemon=True)
                reader.start()
                reader.join(1)
                self.assertFalse(reader.is_alive())
                self.assertIsInstance(errors[0], RuntimeError)
            finally:
                release.set()
                closer.join(5)
        self.assertFalse(closer.is_alive())
        client.close()

    def test_a_call_that_meets_a_closing_client_was_not_made(self) -> None:
        client = Client()
        client.close()
        with patch.object(client._calls, "check"):  # As if it had closed right after the check.
            for call in (client.list_queues, lambda: client.enqueue("q")):
                with self.assertRaisesRegex(RuntimeError, "^Client closed$"):
                    call()

    def test_a_call_that_has_not_started_gets_the_reason_of_the_close(self) -> None:
        async def run() -> None:
            async def operation() -> None:
                self.fail("it must not start")

            calls = SyncCalls(asyncio.get_running_loop())
            got: list[Exception] = []

            def call() -> None:
                try:
                    calls.call(operation())
                except Exception as error:
                    got.append(error)

            thread = threading.Thread(target=call)
            thread.start()
            time.sleep(0.1)  # The loop is busy, so the call waits for its start.
            reason = LeaseLostError("taken back")
            calls.close(reason)
            await asyncio.to_thread(thread.join, 5)
            self.assertEqual(got, [reason])

        asyncio.run(run())

    @unittest.skipUnless(hasattr(signal, "setitimer"), "requires setitimer")
    def test_exceptions_from_signals_never_freeze_the_client(self) -> None:
        """Python 3.14 can leave a `with lock:` locked when a signal handler raises."""

        class Reply(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_GET(self) -> None:
                self.answer({"queues": []})

            def do_POST(self) -> None:
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                jobs = [{"id": job["payload"], "duplicate": False} for job in body.get("jobs", [body])]
                self.answer({"jobs": jobs} if "jobs" in body else jobs[0])

            def answer(self, value: object) -> None:
                data = json.dumps(value).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *args: object) -> None:
                pass

        class Interrupted(BaseException):
            pass

        armed = False

        def interrupt(*_: object) -> None:
            if armed:
                raise Interrupted

        http = ThreadingHTTPServer(("127.0.0.1", 0), Reply)
        http.daemon_threads = True
        threading.Thread(target=http.serve_forever, daemon=True).start()
        self.addCleanup(http.server_close)
        self.addCleanup(http.shutdown)
        client = Client(f"http://127.0.0.1:{http.server_port}", retries=0)
        interrupts = wrong = 0
        self.enterContext(warnings.catch_warnings())
        warnings.simplefilter("ignore", RuntimeWarning)  # A call that never started was never awaited.
        old = signal.signal(signal.SIGALRM, interrupt)
        try:
            end = time.monotonic() + 1.5
            i = 0
            while time.monotonic() < end:
                i += 1
                try:
                    armed = True
                    signal.setitimer(signal.ITIMER_REAL, random.uniform(0.00001, 0.0008))
                    wrong += client.enqueue("q", f"main-{i}").id != f"main-{i}"
                    client.list_queues()
                    # Not a call: an alarm that comes now would raise after the `try`.
                    armed = False
                except Interrupted:
                    armed = False
                    interrupts += 1
        finally:
            signal.signal(signal.SIGALRM, signal.SIG_IGN)
            signal.setitimer(signal.ITIMER_REAL, 0)
            signal.signal(signal.SIGALRM, old)
        self.assertGreater(interrupts, 50)
        self.assertEqual(wrong, 0)
        after: list[str] = []

        def use() -> None:
            after.append(client.enqueue("q", "other").id)
            client.list_queues()
            client.close()
            after.append("closed")

        other = threading.Thread(target=use, daemon=True)
        other.start()
        other.join(5)
        self.assertEqual(after, ["other", "closed"])

    @unittest.skipUnless(hasattr(os, "fork"), "requires fork")
    def test_client_in_a_forked_child(self) -> None:
        with Client() as client:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", DeprecationWarning)
                child = os.fork()
            if child == 0:
                signal.alarm(3)
                code = 1
                try:
                    client.list_queues()
                except RuntimeError as error:
                    code = 0 if "fork" in str(error) else 2
                finally:
                    os._exit(code)
            self.assertEqual(os.waitstatus_to_exitcode(os.waitpid(child, 0)[1]), 0)

    @unittest.skipUnless(hasattr(os, "fork"), "requires fork")
    def test_closing_an_inherited_client_is_harmless(self) -> None:
        with Client() as client:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", DeprecationWarning)
                child = os.fork()
            if child == 0:
                signal.alarm(3)
                code = 1
                try:
                    client.close()
                    with client:
                        pass
                    code = 0
                finally:
                    os._exit(code)
            self.assertEqual(os.waitstatus_to_exitcode(os.waitpid(child, 0)[1]), 0)
            self.assertTrue(client._thread.is_alive())

    @unittest.skipUnless(hasattr(os, "fork"), "requires fork")
    def test_forked_child_does_not_stop_the_parent_worker(self) -> None:
        for sig in (signal.SIGTERM, signal.SIGINT):
            with self.subTest(sig=sig), warnings.catch_warnings():
                warnings.simplefilter("ignore", DeprecationWarning)
                old = signal.signal(sig, signal.SIG_DFL)
                try:
                    with _signals(lambda: None):
                        child = os.fork()
                        if child == 0:
                            os.kill(os.getpid(), sig)
                            os._exit(1)
                        self.assertEqual(os.waitstatus_to_exitcode(os.waitpid(child, 0)[1]), -sig)
                finally:
                    signal.signal(sig, old)

    @unittest.skipUnless(hasattr(os, "fork"), "requires fork")
    def test_child_does_not_inherit_the_parent_asyncio_interrupt(self) -> None:
        async def run() -> None:
            with _signals(lambda: None), warnings.catch_warnings():
                warnings.simplefilter("ignore", DeprecationWarning)
                child = os.fork()
                if child == 0:
                    try:
                        signal.raise_signal(signal.SIGINT)
                    except KeyboardInterrupt:
                        os._exit(0)
                    os._exit(1)
                _, status = await asyncio.to_thread(os.waitpid, child, 0)
                self.assertEqual(os.waitstatus_to_exitcode(status), 0)

        asyncio.run(run())

    def test_only_the_first_signal_requests_shutdown(self) -> None:
        seen: list[str] = []
        for sig in (signal.SIGINT, signal.SIGTERM):
            seen.clear()
            old = signal.signal(sig, lambda *_: seen.append("previous"))
            try:
                with _signals(lambda: seen.append("stop")):
                    signal.raise_signal(sig)
                    signal.raise_signal(sig)
                self.assertEqual(seen, ["stop", "previous"])
            finally:
                signal.signal(sig, old)

    def test_signal_during_sync_worker_startup(self) -> None:
        install = signal.signal

        def interrupt(sig: int, handler: Any) -> Any:
            old = install(sig, handler)
            if sig == signal.SIGTERM and getattr(handler, "__name__", "") == "_stop_all":
                handler(sig, None)
            return old

        with Client() as client, patch.object(signal, "signal", interrupt):
            worker = Worker(client, ["jobs"])
            worker.run()
            self.assertIsNone(worker._worker._claiming)
            with self.assertRaises(RuntimeError):
                worker.start()

    def test_native_signal_handlers_are_left_alone(self) -> None:
        with (
            patch.object(signal, "getsignal", return_value=None),
            patch.object(signal, "signal", return_value=None) as install,
        ):
            with _signals(lambda: None):
                pass
            install.assert_not_called()


@unittest.skipUnless(BINARY, "Set SYSTOLE_BIN to test the server")
class Handlers(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        asyncio.get_running_loop().set_debug(False)
        self.url = self.enterContext(server(BINARY))
        self.client = await self.enterAsyncContext(AsyncClient(self.url, token=TOKEN))
        self.errors: list[Exception] = []
        self.worker = AsyncWorker(self.client, ["q"], on_error=self.report)
        self.addAsyncCleanup(self.worker.stop, 0)

    def report(self, error: Exception, job: JobInfo | None) -> None:
        self.errors.append(error)

    async def test_cancelled_dependency_fails_the_job(self) -> None:
        @self.worker.handler("async")
        async def dependency(payload: object, ctx: AsyncContext) -> None:
            future = asyncio.get_running_loop().create_future()
            future.cancel()
            await future

        @self.worker.handler("sync")
        def blocking(payload: object, ctx: Context) -> None:
            raise FutureCancelled()

        jobs = [await self.client.enqueue("q", name=name, max_attempts=1) for name in ("sync", "async")]
        await self.worker.start()
        async with asyncio.timeout(5):
            for item in jobs:
                failed = await until(self.client, item.id, "failed")
                self.assertIn("CancelledError", failed.error or "")
        self.assertEqual(len(self.errors), 2)

    async def test_empty_iterator_in_handler_and_step(self) -> None:
        @self.worker.handler("handler")
        def empty(payload: object, ctx: Context) -> int:
            return next(iter([]))

        @self.worker.handler("step")
        async def step(payload: object, ctx: AsyncContext) -> None:
            await ctx.step("lookup", lambda: next(iter([])))

        jobs = [await self.client.enqueue("q", name=name, max_attempts=1) for name in ("handler", "step")]
        await self.worker.start()
        async with asyncio.timeout(5):
            for item in jobs:
                failed = await until(self.client, item.id, "failed")
                self.assertIn("StopIteration", failed.error or "")
        self.assertEqual(len(self.errors), 2)

    async def test_exit_in_sync_handler_does_not_end_the_client_loop(self) -> None:
        with Client(self.url, token=TOKEN) as client:
            worker = Worker(client, ["q"], on_error=self.report)

            @worker.handler()
            def exit_handler(payload: int, ctx: Context) -> None:
                if payload:
                    sys.exit(2)
                raise KeyboardInterrupt()

            jobs = [client.enqueue("q", n, max_attempts=1) for n in (1, 0)]
            worker.start()
            try:
                async with asyncio.timeout(5):
                    for item, kind in zip(jobs, ("SystemExit", "KeyboardInterrupt"), strict=True):
                        failed = await until(self.client, item.id, "failed")
                        self.assertIn(kind, failed.error or "")
                self.assertTrue(client.list_queues())
            finally:
                if client._thread.is_alive():
                    worker.stop(0)
        self.assertEqual(len(self.errors), 2)

    async def test_stop_in_handler_finishes_the_job(self) -> None:
        with Client(self.url, token=TOKEN) as c:
            worker = Worker(c, ["q"], on_error=self.report)

            @worker.handler()
            def last(payload: object, ctx: Context) -> str:
                worker.stop(timeout=2)
                return "done"

            item = c.enqueue("q", max_attempts=1)
            await asyncio.wait_for(asyncio.to_thread(worker.run), 6)
            job = c.get_job(item.id)
            assert job
            self.assertEqual((job.state, job.result, self.errors), ("completed", "done", []))

    async def test_error_callback_can_use_the_sync_client(self) -> None:
        with Client(self.url, token=TOKEN) as c:

            def notify(error: Exception, job: JobInfo | None) -> None:
                assert job
                c.enqueue("alerts", job.id)

            worker = Worker(c, ["q"], on_error=notify)

            @worker.handler()
            def fail(payload: object, ctx: Context) -> None:
                raise JobError("bad", retry=False)

            item = c.enqueue("q")
            with worker:
                await until(self.client, item.id, "failed")
            alerts = c.list_jobs(queue="alerts")
            self.assertEqual(len(alerts), 1)
            alert = c.get_job(alerts[0].id)
            assert alert
            self.assertEqual(alert.payload, item.id)

    async def test_invalid_keys_fail_once_before_any_effect(self) -> None:
        effects: list[str] = []

        @self.worker.handler()
        async def job(key: str, ctx: AsyncContext) -> None:
            await ctx.step(key, lambda: effects.append(key))

        jobs = await self.client.enqueue_many(
            [
                {"queue": "q", "payload": key, "max_attempts": 2, "backoff": {"kind": "fixed", "base_ms": 1}}
                for key in ("pay\x1f", "pay\x85", "x" * 191)
            ]
        )
        await self.worker.start()
        failed = [await until(self.client, item.id, "failed") for item in jobs]
        self.assertEqual([job.attempt for job in failed], [1, 1, 1])
        self.assertEqual(effects, [])
        self.assertTrue(all(not job.steps for job in failed))

    async def test_invalid_waits_leave_no_deadline_on_manual_retry(self) -> None:
        fixed = False

        @self.worker.handler()
        async def wait(kind: str, ctx: AsyncContext) -> str:
            if kind == "sleep":
                await ctx.sleep("pause", 0 if fixed else 315_360_000_001)
            else:
                await ctx.wait_for_signal("go", 0 if fixed else 2**63)
            return "done"

        jobs = [await self.client.enqueue("q", kind, max_attempts=1) for kind in ("sleep", "signal")]
        await self.worker.start()
        failed = [await until(self.client, item.id, "failed") for item in jobs]
        self.assertEqual([job.steps for job in failed], [[], []])
        fixed = True
        for item in jobs:
            await self.client.retry(item.id)
            self.assertEqual((await until(self.client, item.id)).result, "done")

    async def test_invalid_retry_delay_fails_without_expiring_the_lease(self) -> None:
        @self.worker.handler()
        def job(delay: int, ctx: Context) -> None:
            raise JobError("later", retry_in_ms=delay)

        jobs = [await self.client.enqueue("q", delay) for delay in (-1, 315_360_000_001, 2**63)]
        await self.worker.start()
        async with asyncio.timeout(5):
            for item in jobs:
                failed = await until(self.client, item.id, "failed")
                self.assertEqual(failed.attempt, 1)
                self.assertIn("retry_in_ms", failed.error or "")

    async def test_bad_step_result_is_not_repeated(self) -> None:
        calls: list[int] = []

        @self.worker.handler()
        async def job(payload: object, ctx: AsyncContext) -> None:
            def effect() -> object:
                calls.append(ctx.attempt)
                return object()

            await ctx.step("effect", effect)

        item = await self.client.enqueue("q", max_attempts=2, backoff={"kind": "fixed", "base_ms": 1})
        await self.worker.start()
        failed = await until(self.client, item.id, "failed")
        self.assertEqual((failed.attempt, calls), (1, [1]))
        self.assertIn("effect", failed.error or "")

    async def test_unpaired_surrogate_in_error_message(self) -> None:
        @self.worker.handler()
        def fail(payload: object, ctx: Context) -> None:
            raise JobError("file-\udcff.csv", retry=False)

        item = await self.client.enqueue("q", max_attempts=2)
        await self.worker.start()
        async with asyncio.timeout(5):
            failed = await until(self.client, item.id, "failed")
        self.assertEqual(failed.attempt, 1)
        self.assertIn(r"file-\udcff.csv", failed.error or "")
        self.assertEqual(len(self.errors), 1)

    async def test_invalid_completion_only_fails_its_own_job(self) -> None:
        @self.worker.handler()
        async def handle(payload: int, ctx: AsyncContext) -> object:
            result: object = payload
            if payload == 1:
                for _ in range(400):
                    result = [result]
            return result

        jobs = await self.client.enqueue_many([{"queue": "q", "payload": i} for i in range(4)])
        await self.worker.start()
        async with asyncio.timeout(5):
            for i, job in enumerate(jobs):
                if i == 1:
                    failed = await until(self.client, job.id, "failed")
                    self.assertEqual(failed.attempt, 1)
                    self.assertIn("nesting", failed.error or "")
                else:
                    self.assertEqual((await until(self.client, job.id)).result, i)
        self.assertEqual(len(self.errors), 1)

    async def test_decorated_and_returned_coroutines(self) -> None:
        async def inner(payload: object, ctx: AsyncContext) -> object:
            await ctx.progress(30)
            return payload

        @self.worker.handler("decorated")
        @functools.wraps(inner)
        def wrapped(payload: object, ctx: AsyncContext) -> Awaitable[object]:
            return inner(payload, ctx)

        @self.worker.handler("plain")
        def plain(payload: object, ctx: Context) -> object:
            return asyncio.sleep(0, result=payload)

        jobs = [await self.client.enqueue("q", 42, name=name) for name in ("decorated", "plain")]
        await self.worker.start()
        for item in jobs:
            self.assertEqual((await until(self.client, item.id)).result, 42)
        self.assertEqual(self.errors, [])

    async def test_task_group_parks_without_an_unhandled_error(self) -> None:
        loop = asyncio.get_running_loop()
        self.addCleanup(loop.set_exception_handler, loop.get_exception_handler())
        unhandled: list[object] = []
        loop.set_exception_handler(lambda _, event: unhandled.append(event["exception"]))

        @self.worker.handler()
        async def handle(payload: object, ctx: AsyncContext) -> str:
            async with asyncio.TaskGroup() as group:
                group.create_task(ctx.sleep("nap", 300))
            return "done"

        item = await self.client.enqueue("q")
        async with self.worker:
            self.assertEqual((await until(self.client, item.id)).result, "done")
        gc.collect()
        self.assertEqual(unhandled + self.errors, [])

    async def test_one_signal_stops_both_workers(self) -> None:
        before = signal.getsignal(signal.SIGTERM)
        second = AsyncWorker(self.client, ["other"])
        tasks = [asyncio.create_task(w.run()) for w in (self.worker, second)]
        try:
            await asyncio.sleep(0)
            handle = signal.getsignal(signal.SIGTERM)
            assert callable(handle)
            handle(signal.SIGTERM, None)
            _, pending = await asyncio.wait(tasks, timeout=3)
            self.assertFalse(pending)
        finally:
            await asyncio.gather(self.worker.stop(), second.stop(), *tasks)
        self.assertIs(signal.getsignal(signal.SIGTERM), before)

    async def test_lost_final_reply_followed_by_lease_refusal(self) -> None:
        upstream = await self.enterAsyncContext(ClientSession())
        attempts: Counter[str] = Counter()

        async def forward(req: web.Request) -> web.Response:
            async with upstream.request(
                req.method,
                self.url + req.path,
                data=await req.read(),
                headers={"Authorization": req.headers["Authorization"], "Content-Type": "application/json"},
            ) as answer:
                body = await answer.read()
                if req.path.endswith(("/wait", "/fail")):
                    attempts[req.path] += 1
                    if attempts[req.path] == 1:
                        self.assertEqual(answer.status, 200)
                        assert req.transport
                        req.transport.close()
                return web.Response(status=answer.status, body=body)

        async def stream(req: web.Request) -> web.StreamResponse:
            response = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
            await response.prepare(req)
            await finish.wait()
            return response

        finish = asyncio.Event()
        app = web.Application()
        app.router.add_get("/v1/events", stream)
        app.router.add_route("*", "/{path:.*}", forward)
        proxy = await self.enterAsyncContext(TestServer(app))
        self.addCleanup(finish.set)
        async with AsyncClient(str(proxy.make_url("/")), token=TOKEN) as client:
            worker = AsyncWorker(client, ["q"], on_error=self.report)

            @worker.handler()
            async def job(wait: bool, ctx: AsyncContext) -> None:
                if wait:
                    await ctx.sleep("nap", 60000)
                else:
                    raise JobError("no retry", retry=False)

            a = await self.client.enqueue("q", True)
            b = await self.client.enqueue("q", False)
            async with worker:
                await until(self.client, a.id, "waiting")
                await until(self.client, b.id, "failed")
        self.assertEqual(attempts, {f"/v1/jobs/{a.id}/wait": 2, f"/v1/jobs/{b.id}/fail": 2})
        self.assertEqual([type(error) for error in self.errors], [JobError])
