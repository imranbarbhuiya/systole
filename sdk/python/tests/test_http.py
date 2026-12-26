import asyncio
import base64
import copy
import hmac
import os
import pickle
import subprocess
import sys
import threading
import time
import unittest
from collections import Counter, deque
from collections.abc import AsyncIterator, Awaitable, Callable
from concurrent.futures import CancelledError
from contextvars import ContextVar
from typing import Any
from unittest.mock import patch

from aiohttp import web
from aiohttp.test_utils import TestServer

from systole_client import (
    AsyncClient,
    AsyncContext,
    AsyncWorker,
    Client,
    Context,
    Enqueued,
    JobCancelledError,
    JobError,
    LeaseLostError,
    SwallowedParkError,
    SystoleError,
    WebhookVerificationError,
    Worker,
    WorkerStoppedError,
    verify_webhook,
)
from systole_client._http import parse_events


def refused(code: str, status: int) -> web.Response:
    return web.json_response({"error": {"code": code, "message": "refused"}}, status=status)


def claim(n: int = 1) -> dict[str, object]:
    return dict(
        id=str(n),
        lease=f"{n}.1",
        queue="test",
        name="test",
        group=None,
        attempt=1,
        max_attempts=2,
        payload=n,
        steps=[],
        signals=[],
        lease_until=30000,
    )


def cut(request: web.Request) -> web.Response:
    assert request.transport
    request.transport.close()
    return web.Response()


class Fake(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        asyncio.get_running_loop().set_debug(False)
        self.calls: Counter[str] = Counter()
        self.bodies: list[dict[str, Any]] = []
        self.sockets: set[object] = set()
        self.stream: Callable[[web.Request, web.StreamResponse], Awaitable[web.StreamResponse]] = self.hold
        self.reply: Callable[[web.Request], Awaitable[web.StreamResponse]]
        self.closed = asyncio.Event()
        app = web.Application(client_max_size=16 * 1024 * 1024)
        app.router.add_route("*", "/{path:.*}", self.route)
        server = TestServer(app)
        await server.start_server()
        self.addAsyncCleanup(server.close)
        self.addCleanup(self.closed.set)
        self.url = str(server.make_url("/"))
        self.client = AsyncClient(self.url, token="test")
        self.addAsyncCleanup(self.client.close)
        self.errors: list[Exception] = []

    async def route(self, req: web.Request) -> web.StreamResponse:
        self.calls[req.path] += 1
        self.sockets.add(req.transport)
        if req.can_read_body:
            self.bodies.append(await req.json())
        if req.headers.get("Authorization") != "Bearer test":
            return refused("unauthorized", 401)
        if req.path == "/v1/events":
            response = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
            await response.prepare(req)
            return await self.stream(req, response)
        return await self.reply(req)

    async def hold(self, req: web.Request, response: web.StreamResponse) -> web.StreamResponse:
        await self.closed.wait()
        return response

    def worker(self, concurrency: int = 1, lease: int = 30000) -> AsyncWorker:
        worker = AsyncWorker(
            self.client,
            ["test"],
            concurrency=concurrency,
            lease_ms=lease,
            on_error=lambda error, job: self.errors.append(error),
        )
        self.addAsyncCleanup(worker.stop, 0)
        return worker

    async def test_lost_enqueue(self) -> None:
        saved: list[dict[str, Any]] = []

        async def reply(req: web.Request) -> web.Response:
            body = self.bodies[-1]
            jobs = body.get("jobs", [body])
            if "unique_key" in jobs[0] and jobs[0] in saved:
                return web.json_response({"id": "3", "duplicate": True})
            saved.extend(jobs)
            return cut(req)

        self.reply = reply
        a, b, c = await asyncio.gather(
            self.client.enqueue("q", 1),
            self.client.enqueue("q", 2),
            self.client.enqueue("q", 3, unique_key="k"),
            return_exceptions=True,
        )
        for exc in (a, b):
            assert isinstance(exc, SystoleError)
            self.assertEqual((exc.code, exc.outcome_unknown), ("network", True))
        self.assertEqual(c, Enqueued("3", True))
        self.assertEqual(sorted(j["payload"] for j in saved), [1, 2, 3])
        self.assertEqual(self.calls["/v1/jobs/batch"], 1)
        with self.assertRaises(SystoleError):
            await self.client.enqueue_many([{"queue": "x"}, {"queue": "y", "unique_key": "k"}])
        self.assertEqual(len(saved), 5)

    async def test_refusal_after_lost_reply(self) -> None:
        codes = {"401": "unauthorized", "403": "forbidden", "409": "conflict", "404": "not_found", "400": "invalid"}

        async def reply(req: web.Request) -> web.Response:
            if self.calls[req.path] == 1:
                return cut(req)
            status = req.path.split("/")[-1] if req.method == "POST" else "401"
            return refused(codes[status], int(status))

        self.reply = reply
        for status, code in codes.items():
            with self.subTest(status=status), self.assertRaises(SystoleError) as caught:
                await self.client.signal("1", status)
            error = caught.exception
            self.assertEqual((error.code, error.status, error.outcome_unknown), (code, int(status), True))
            self.assertTrue(pickle.loads(pickle.dumps(error)).outcome_unknown)
        with self.assertRaises(SystoleError) as caught:
            await self.client.list_queues()
        self.assertFalse(caught.exception.outcome_unknown)
        self.assertEqual(list(self.calls.values()), [2] * (len(codes) + 1))

    async def test_a_bad_job_fails_alone_after_a_lost_answer(self) -> None:
        async def reply(req: web.Request) -> web.Response:
            if len(self.bodies) == 1:
                return cut(req)
            body = self.bodies[-1]
            jobs = body.get("jobs", [body])
            if any(job["payload"] == 1 for job in jobs):
                return refused("invalid", 400)
            rows = [dict(id=str(job["payload"]), duplicate=False) for job in jobs]
            return web.json_response({"jobs": rows} if "jobs" in body else rows[0])

        self.reply = reply
        good, bad, other = await asyncio.gather(
            *(self.client.enqueue("q", i, unique_key=str(i)) for i in range(3)), return_exceptions=True
        )
        self.assertEqual((good, other), (Enqueued("0", False), Enqueued("2", False)))
        assert isinstance(bad, SystoleError)
        self.assertEqual((bad.code, bad.outcome_unknown), ("invalid", True))

    async def test_a_step_can_be_tried_again_after_its_result_was_refused(self) -> None:
        done = asyncio.Event()

        async def reply(req: web.Request) -> web.Response:
            if req.path == "/v1/claim":
                return web.json_response({"jobs": [claim(1)] if self.calls[req.path] == 1 else []})
            if req.path.endswith("/steps/save"):
                if self.bodies[-1]["result"] == "big":
                    return refused("too_large", 413)
                return web.json_response({"result": self.bodies[-1]["result"]})
            done.set()
            return web.json_response({"results": [{"ok": True}]})

        self.reply = reply
        worker = self.worker()

        @worker.handler("test")
        async def handle(value: int, ctx: AsyncContext) -> object:
            try:
                return await ctx.step("save", lambda: "big")
            except SystoleError:
                return await ctx.step("save", lambda: "small")

        await worker.start()
        await asyncio.wait_for(done.wait(), 4)
        await worker.stop()
        self.assertEqual(self.bodies[-1]["jobs"][0]["result"], "small")
        self.assertEqual(self.errors, [])

    async def test_a_sleep_can_be_tried_again_after_its_save_was_cut_short(self) -> None:
        done = asyncio.Event()

        async def reply(req: web.Request) -> web.Response:
            if req.path == "/v1/claim":
                return web.json_response({"jobs": [claim(1)] if self.calls[req.path] == 1 else []})
            if "/steps/" in req.path:
                if self.calls[req.path] == 1:
                    await asyncio.sleep(0.3)
                return web.json_response({"result": self.bodies[-1]["result"]})
            done.set()
            return web.json_response({"state": "waiting"})

        self.reply = reply
        worker = self.worker()

        @worker.handler("test")
        async def handle(value: int, ctx: AsyncContext) -> object:
            try:
                async with asyncio.timeout(0.05):
                    await ctx.sleep("nap", 60_000)
            except TimeoutError:
                await ctx.sleep("nap", 60_000)
            return None

        await worker.start()
        await asyncio.wait_for(done.wait(), 4)
        await worker.stop()
        self.assertEqual(self.calls["/v1/jobs/1/wait"], 1)
        self.assertEqual(self.errors, [])

    async def test_refused_job_in_shared_request(self) -> None:
        async def reply(req: web.Request) -> web.Response:
            body = self.bodies[-1]
            jobs = body.get("jobs", [body])
            if any(job["payload"] == 37 for job in jobs):
                return refused("invalid", 400)
            rows = [dict(id=str(j["payload"]), duplicate=False) for j in jobs]
            return web.json_response({"jobs": rows} if "jobs" in body else rows[0])

        self.reply = reply
        answers = await asyncio.gather(
            *(self.client.enqueue("q", i) for i in range(128)), return_exceptions=True
        )
        for i, answer in enumerate(answers):
            if i == 37:
                assert isinstance(answer, SystoleError)
                self.assertEqual(answer.code, "invalid")
            else:
                self.assertEqual(answer, Enqueued(str(i), False))
        self.assertLess(len(self.bodies), 20)
        self.assertEqual(len(self.sockets), 1)

    async def test_foreign_answers_and_redirects(self) -> None:
        for status, body in [
            (502, "<html>"),
            (200, "<html>"),
            (200, "{}"),
            (200, '{"id":3}'),
            (503, '{"error":{"code":"unknown","message":"busy"}}'),
            (502, '{"error":{"code":"invalid","message":"wrong status"}}'),
            (307, "redirect"),
        ]:

            async def reply(req: web.Request) -> web.Response:
                return web.Response(status=status, text=body, headers={"Location": self.url + "elsewhere"})

            self.reply = reply
            with self.assertRaises(SystoleError) as caught:
                await self.client.enqueue("q")
            self.assertEqual(caught.exception.code, "unexpected_response")
            self.assertTrue(caught.exception.outcome_unknown)
        self.assertEqual(self.calls, {"/v1/jobs": 7})

    async def test_only_definite_overload_can_repeat_unkeyed_writes(self) -> None:
        async def reply(req: web.Request) -> web.Response:
            if self.calls[req.path] == 1:
                return refused("overloaded", 503)
            return refused("commit_unknown", 503)

        self.reply = reply
        with self.assertRaises(SystoleError) as caught:
            await self.client.enqueue("q")
        self.assertEqual((caught.exception.code, caught.exception.status), ("commit_unknown", 503))
        self.assertTrue(caught.exception.outcome_unknown)
        self.assertEqual(self.calls["/v1/jobs"], 2)

    async def test_timeout_and_disconnected_delete(self) -> None:
        async def reply(req: web.Request) -> web.Response:
            if req.method == "DELETE":
                return cut(req)
            await self.closed.wait()
            return web.json_response({"queues": []})

        self.reply = reply
        with self.assertRaises(SystoleError):
            await self.client.delete_schedule("s")
        self.assertEqual(self.calls["/v1/schedules/s"], 1)
        async with AsyncClient(self.url, token="test", timeout=0.05, retries=0) as client:
            with self.assertRaises(SystoleError) as caught:
                await client.list_queues()
            self.assertEqual(caught.exception.code, "network")
            self.assertIn("no answer", str(caught.exception))

    async def test_read_retries(self) -> None:
        async def reply(req: web.Request) -> web.Response:
            if self.calls[req.path] == 1:
                return cut(req)
            return web.json_response({"queues": []})

        self.reply = reply
        self.assertEqual(await self.client.list_queues(), [])
        self.assertEqual(self.calls["/v1/queues"], 2)

    async def test_cancelled_save_reuses_the_computed_step(self) -> None:
        deadline = asyncio.timeout(None)
        saves: list[object] = []
        effects = 0
        finished = asyncio.Event()

        async def reply(req: web.Request) -> web.Response:
            if req.path == "/v1/claim":
                return web.json_response({"jobs": [claim()] if self.calls[req.path] == 1 else []})
            if req.path.endswith("/steps/pay"):
                saves.append(self.bodies[-1]["result"])
                if len(saves) == 1:
                    deadline.reschedule(asyncio.get_running_loop().time())
                    await self.closed.wait()
                return web.json_response({"result": saves[0]})
            finished.set()
            return web.json_response({"results": [{"ok": True}]})

        self.reply = reply
        worker = self.worker()

        @worker.handler("test")
        async def handle(value: int, ctx: AsyncContext) -> object:
            receipt: list[int] = []

            async def pay() -> list[int]:
                nonlocal effects
                effects += 1
                receipt.append(effects)
                return receipt

            with self.assertRaises(TimeoutError):
                async with deadline:
                    await ctx.step("pay", pay)
            receipt.append(99)
            return await ctx.step("pay", pay)

        async with worker:
            await asyncio.wait_for(finished.wait(), 5)
        self.assertEqual((effects, saves, self.errors), (1, [[1], [1]], []))
        self.assertEqual(self.bodies[-1]["jobs"][0]["result"], [1])

    async def test_sync_step_retries_only_the_save(self) -> None:
        finished = asyncio.Event()
        effects: list[int] = []

        async def reply(req: web.Request) -> web.Response:
            if req.path == "/v1/claim":
                return web.json_response({"jobs": [claim()] if self.calls[req.path] == 1 else []})
            if req.path.endswith("/steps/pay"):
                if self.calls[req.path] == 1:
                    return refused("unauthorized", 401)
                return web.json_response({"result": self.bodies[-1]["result"]})
            finished.set()
            return web.json_response({"results": [{"ok": True}]})

        self.reply = reply
        worker = self.worker()

        @worker.handler("test")
        def handle(value: int, ctx: Context) -> object:
            with self.assertRaises(SystoleError):
                ctx.step("pay", lambda: effects.append(1))
            return ctx.step("pay", lambda: effects.append(2))

        async with worker:
            await asyncio.wait_for(finished.wait(), 5)
        self.assertEqual((effects, self.errors), ([1], []))

    async def test_unexpected_worker_loop_errors_end_run(self) -> None:
        async def reply(req: web.Request) -> web.Response:
            return web.json_response({"jobs": []})

        self.reply = reply
        for method in ("request", "events"):
            with self.subTest(method=method):
                worker = AsyncWorker(
                    self.client, ["test"], on_error=lambda error, job: self.errors.append(error)
                )
                cause = RuntimeError(method)
                with patch.object(self.client._http, method, side_effect=cause):
                    task = asyncio.create_task(worker.run())
                    try:
                        _, pending = await asyncio.wait([task], timeout=2)
                        self.assertFalse(pending)
                        with self.assertRaises(RuntimeError) as caught:
                            await task
                        self.assertIs(caught.exception, cause)
                        self.assertIn(cause, self.errors)
                    finally:
                        task.cancel()
                        await asyncio.gather(task, return_exceptions=True)

    async def test_closed_client_stops_the_worker(self) -> None:
        ready = asyncio.Event()

        async def reply(req: web.Request) -> web.Response:
            ready.set()
            return web.json_response({"jobs": []})

        self.reply = reply
        worker = AsyncWorker(
            self.client, ["test"], poll_interval_ms=50, on_error=lambda error, job: self.errors.append(error)
        )
        task = asyncio.create_task(worker.run())
        try:
            await asyncio.wait_for(ready.wait(), 5)
            await self.client.close()
            _, pending = await asyncio.wait([task], timeout=3)
            self.assertFalse(pending)
            with self.assertRaisesRegex(RuntimeError, "closed") as caught:
                await task
            self.assertIn(caught.exception, self.errors)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def test_c1_controls_are_refused_before_sending(self) -> None:
        async def reply(req: web.Request) -> web.Response:
            return refused("invalid", 400)

        self.reply = reply
        for operation in (
            self.client.enqueue("x\x80"),
            self.client.enqueue("q", name="x\x85"),
            self.client.enqueue("q", group="x\x9f"),
            self.client.enqueue("q", unique_key="x\x90"),
            self.client.signal("1", "x\x9b"),
        ):
            with self.subTest(call=operation), self.assertRaises(ValueError):
                await operation
        self.assertFalse(self.calls)

    async def test_lost_step_and_batched_completion(self) -> None:
        size = 32
        complete = asyncio.Event()
        steps = 0
        answers: list[list[dict[str, Any]]] = []

        async def reply(req: web.Request) -> web.Response:
            if req.path == "/v1/claim":
                jobs = [claim(i) for i in range(size)] if self.calls[req.path] == 1 else []
                return web.json_response({"jobs": jobs})
            if req.path.endswith("/steps/save"):
                if self.calls[req.path] == 1:
                    return cut(req)
                return web.json_response({"result": "saved"})
            answers.append(self.bodies[-1]["jobs"])
            if self.calls[req.path] == 1:
                return cut(req)
            if self.calls[req.path] == 3:
                return web.json_response({"results": [{"ok": True}]})
            complete.set()
            return web.json_response(
                {"results": [{"error": {"code": "lease_lost", "message": "old"}} for _ in answers[-1]]}
            )

        self.reply = reply
        worker = self.worker(size)

        @worker.handler("test")
        async def handle(value: int, ctx: AsyncContext) -> object:
            async def save() -> str:
                nonlocal steps
                steps += 1
                return "input"

            return await ctx.step("save", save) if value == 0 else value

        await worker.start()
        await asyncio.wait_for(complete.wait(), 4)
        await worker.stop()
        self.assertEqual(steps, 1)
        self.assertEqual(answers[0], answers[1])
        self.assertEqual(len(answers[0]), size - 1)
        self.assertEqual(answers[-1][0]["result"], "saved")
        self.assertEqual(self.calls["/v1/jobs/0/steps/save"], 2)
        self.assertEqual(len(answers), 3)
        self.assertEqual(self.errors, [])

    async def test_lease_refusal_after_overload_or_lost_step_is_still_a_loss(self) -> None:
        async def reply(req: web.Request) -> web.Response:
            if req.path == "/v1/claim":
                jobs = [claim(1), claim(2)] if self.calls[req.path] == 1 else []
                return web.json_response({"jobs": jobs})
            if req.path == "/v1/next":
                return refused("not_found", 404)
            if req.path.endswith("/heartbeat"):
                return web.json_response({"cancelled": False})
            if req.path.endswith("/steps/time"):
                return cut(req) if self.calls[req.path] == 1 else refused("lease_lost", 409)
            if "/steps/" in req.path:
                return web.json_response({"result": self.bodies[-1]["result"]})
            if req.path.endswith("/wait") and self.calls[req.path] == 1:
                return refused("overloaded", 503)
            return refused("lease_lost", 409)

        self.reply = reply
        worker = self.worker(2)

        @worker.handler("test")
        async def handle(value: int, ctx: AsyncContext) -> None:
            if value == 1:
                await ctx.sleep("pause", 60000)
            else:
                await ctx.step("time", lambda: 42)

        await worker.start()
        async with asyncio.timeout(5):
            while len(self.errors) < 2:
                await asyncio.sleep(0.01)
        await worker.stop()
        self.assertEqual([type(error) for error in self.errors], [LeaseLostError, LeaseLostError])
        self.assertEqual(self.calls["/v1/jobs/1/wait"], 2)
        self.assertEqual(self.calls["/v1/jobs/2/steps/time"], 2)

    async def test_lease_lost_stops_writes(self) -> None:
        reason: list[BaseException | None] = []
        done = asyncio.Event()

        async def reply(req: web.Request) -> web.Response:
            if req.path == "/v1/claim":
                return web.json_response({"jobs": [claim()] if self.calls[req.path] == 1 else []})
            return cut(req)

        self.reply = reply
        worker = self.worker(lease=2000)

        @worker.handler("test")
        async def handle(value: int, ctx: AsyncContext) -> str:
            await ctx.wait_cancelled()
            reason.append(ctx.reason)
            done.set()
            return "stale"

        await worker.start()
        await asyncio.wait_for(done.wait(), 6)
        await worker.stop()
        self.assertIsInstance(reason[0], LeaseLostError)
        self.assertIsInstance(self.errors[-1], LeaseLostError)
        self.assertGreater(self.calls["/v1/jobs/1/heartbeat"], 1)
        # The result is offered once, since the server may still count the lease.
        self.assertEqual((self.calls["/v1/complete"], self.calls["/v1/jobs/1/fail"]), (1, 0))

    async def test_an_answer_about_the_result_counts_after_the_lease(self) -> None:
        async def reply(req: web.Request) -> web.Response:
            if req.path == "/v1/claim":
                return web.json_response({"jobs": [claim()] if self.calls[req.path] == 1 else []})
            if req.path == "/v1/complete":
                await asyncio.sleep(0.8)
                done.set()
                return web.json_response({"results": [{"ok": True}]})
            return cut(req)

        self.reply = reply
        done = asyncio.Event()
        worker = self.worker(lease=2000)

        @worker.handler("test")
        async def handle(value: int, ctx: AsyncContext) -> str:
            await asyncio.sleep(1.5)
            return "done"

        await worker.start()
        await asyncio.wait_for(done.wait(), 6)
        await worker.stop()
        self.assertFalse([error for error in self.errors if isinstance(error, LeaseLostError)])
        self.assertEqual(self.calls["/v1/complete"], 1)

    async def test_cut_stream_and_cancellation_hint(self) -> None:
        running = asyncio.Event()
        cancelled = asyncio.Event()
        reasons: list[BaseException | None] = []

        async def stream(req: web.Request, response: web.StreamResponse) -> web.StreamResponse:
            if self.calls[req.path] == 1:
                await response.write(b'event: ready\ndata: {"que')
                cut(req)
                return response
            await running.wait()
            for chunk in (b"event: cancel", b"led\r", b'\ndata: {"id":"1"}\r\n\r', b"\n"):
                await response.write(chunk)
            await self.closed.wait()
            return response

        claimed = False

        async def reply(req: web.Request) -> web.Response:
            nonlocal claimed
            if req.path.endswith("/heartbeat"):
                return web.json_response({"cancelled": True, "lease_until": 0})
            if self.calls["/v1/events"] >= 2 and not claimed:
                claimed = True
                return web.json_response({"jobs": [claim()]})
            return web.json_response({"jobs": []})

        self.reply = reply
        self.stream = stream
        worker = self.worker()

        @worker.handler("test")
        async def handle(value: int, ctx: AsyncContext) -> None:
            running.set()
            await ctx.wait_cancelled()
            reasons.append(ctx.reason)
            cancelled.set()

        await worker.start()
        await asyncio.wait_for(cancelled.wait(), 4)
        await worker.stop()
        self.assertEqual(self.calls["/v1/events"], 2)
        self.assertEqual(self.calls["/v1/jobs/1/heartbeat"], 1)
        self.assertIsInstance(reasons[0], JobCancelledError)
        self.assertFalse(self.calls["/v1/complete"])

    async def test_a_refused_lease_ends_the_handler(self) -> None:
        stopped = asyncio.Event()

        async def reply(req: web.Request) -> web.Response:
            if req.path == "/v1/claim":
                return web.json_response({"jobs": [claim()] if self.calls[req.path] == 1 else []})
            return refused("lease_lost", 409)

        self.reply = reply
        worker = self.worker()

        @worker.handler("test")
        async def handle(value: int, ctx: AsyncContext) -> str:
            try:
                await ctx.progress(25)
            finally:
                stopped.set()
            return "must not be saved"

        await worker.start()
        await asyncio.wait_for(stopped.wait(), 5)
        await worker.stop()
        self.assertEqual(len(self.errors), 1)
        self.assertIsInstance(self.errors[0], LeaseLostError)
        self.assertEqual(self.calls["/v1/complete"] + self.calls["/v1/jobs/1/fail"], 0)

    async def test_stop_is_bounded_even_if_handler_ignores_cancellation(self) -> None:
        running = asyncio.Event()
        release = asyncio.Event()
        returned = asyncio.Event()

        async def reply(req: web.Request) -> web.Response:
            return web.json_response({"jobs": [claim()]})

        self.reply = reply
        worker = self.worker()

        @worker.handler("test")
        async def handle(value: int, ctx: AsyncContext) -> str:
            running.set()
            try:
                await release.wait()
            except asyncio.CancelledError:
                await release.wait()
            returned.set()
            return "too late"

        await worker.start()
        await asyncio.wait_for(running.wait(), 5)
        try:
            await asyncio.wait_for(worker.stop(timeout=0), 4)
            self.assertEqual(len(self.errors), 1)
        finally:
            release.set()
        await asyncio.wait_for(returned.wait(), 4)
        self.assertEqual(self.calls["/v1/complete"] + self.calls["/v1/jobs/1/fail"], 0)

    async def test_close_before_the_enqueue_batch_runs(self) -> None:
        call = asyncio.create_task(self.client.enqueue("test"))
        await asyncio.sleep(0)
        await self.client.close()
        with self.assertRaises(SystoleError) as caught:
            await asyncio.wait_for(call, 2)
        self.assertTrue(caught.exception.outcome_unknown)
        self.assertFalse(self.calls)

    async def test_client_close_reports_unknown_enqueue_outcome(self) -> None:
        sent = asyncio.Event()

        async def reply(req: web.Request) -> web.Response:
            sent.set()
            await self.closed.wait()
            return web.Response()

        self.reply = reply
        call = asyncio.create_task(self.client.enqueue("test"))
        await asyncio.wait_for(sent.wait(), 3)
        await self.client.close()
        with self.assertRaises(SystoleError) as caught:
            await asyncio.wait_for(call, 2)
        self.assertTrue(caught.exception.outcome_unknown)

        sent.clear()
        with Client(self.url, token="test") as client:
            sync_call = asyncio.create_task(asyncio.to_thread(client.enqueue, "test"))
            await asyncio.wait_for(sent.wait(), 3)
        with self.assertRaises(SystoleError) as caught:
            await asyncio.wait_for(sync_call, 2)
        self.assertTrue(caught.exception.outcome_unknown)

    async def test_close_does_not_strand_another_thread(self) -> None:
        reading = asyncio.Event()

        async def reply(req: web.Request) -> web.Response:
            reading.set()
            await self.closed.wait()
            return web.json_response({"queues": []})

        self.reply = reply
        with Client(self.url, token="test") as client:

            def read() -> None:
                try:
                    client.list_queues()
                except (SystoleError, CancelledError, RuntimeError):
                    pass

            thread = threading.Thread(target=read, daemon=True)
            thread.start()
            await asyncio.wait_for(reading.wait(), 5)
        thread.join(timeout=1)
        self.assertFalse(thread.is_alive())

    async def test_stop_releases_a_thread_waiting_for_a_step_reply(self) -> None:
        saving = asyncio.Event()
        reply_allowed = asyncio.Event()
        returned = threading.Event()
        reasons: list[Exception] = []

        async def reply(req: web.Request) -> web.Response:
            if req.path == "/v1/claim":
                return web.json_response({"jobs": [claim()]})
            saving.set()
            await reply_allowed.wait()
            return web.json_response({"result": 1})

        self.reply = reply
        with Client(self.url, token="test") as client:
            worker = Worker(
                client, ["test"], concurrency=1, on_error=lambda error, job: self.errors.append(error)
            )

            @worker.handler("test")
            def handle(value: int, ctx: Context) -> None:
                try:
                    ctx.step("save", lambda: value)
                except WorkerStoppedError as exc:
                    reasons.append(exc)
                finally:
                    returned.set()

            worker.start()
            try:
                await asyncio.wait_for(saving.wait(), 5)
                await asyncio.to_thread(worker.stop, 0)
                self.assertTrue(await asyncio.to_thread(returned.wait, 2))
                self.assertEqual(len(reasons), 1)
            finally:
                reply_allowed.set()
                await asyncio.to_thread(returned.wait, 5)
                worker.stop(0)

    async def test_stop_during_claim(self) -> None:
        received = asyncio.Event()
        release = asyncio.Event()

        async def reply(req: web.Request) -> web.Response:
            if req.path.endswith("claim"):
                received.set()
                await release.wait()
                return web.json_response({"jobs": [claim()]})
            return web.json_response({"state": "waiting"})

        self.reply = reply
        worker = self.worker()
        await worker.start()
        await asyncio.wait_for(received.wait(), 2)
        stop = asyncio.create_task(worker.stop())
        await asyncio.sleep(0)
        release.set()
        await stop
        self.assertEqual(self.calls["/v1/jobs/1/wait"], 1)
        self.assertEqual(self.bodies[-1], {"lease": "1.1", "timeout_ms": 1})
        self.assertEqual(self.errors, [])


    async def test_contextvars_do_not_leak_between_jobs_or_enqueues(self) -> None:
        tenant: ContextVar[str] = ContextVar("tenant", default="clean")
        base_tag: ContextVar[str] = ContextVar("base_tag", default="unset")
        total = 40

        for mode, concurrency in [
            ("async-async", 1),
            ("async-async", 4),
            ("async-sync", 1),
            ("async-sync", 4),
        ]:
            with self.subTest(mode=mode, concurrency=concurrency):
                seq = 0
                leaks: list[str] = []
                done_count = 0
                all_done = asyncio.Event()
                tag_tok = base_tag.set("from-start")

                def next_jobs(limit: int) -> list[dict[str, object]]:
                    nonlocal seq
                    out: list[dict[str, object]] = []
                    for _ in range(min(limit, total - seq)):
                        seq += 1
                        c = claim(seq)
                        c["name"] = "set" if seq % 2 == 1 else "read"
                        c["payload"] = seq
                        out.append(c)
                    return out

                async def reply(req: web.Request) -> web.Response:
                    if req.path == "/v1/next":
                        return refused("not_found", 404)
                    if req.path == "/v1/claim":
                        return web.json_response({"jobs": next_jobs(self.bodies[-1]["limit"])})
                    if req.path == "/v1/complete":
                        body = self.bodies[-1]
                        resp: dict[str, object] = {"results": [{"ok": True} for _ in body["jobs"]]}
                        if "claim" in body:
                            resp["jobs"] = next_jobs(body["claim"]["limit"])
                        return web.json_response(resp)
                    return web.json_response({"ok": True})

                self.reply = reply
                worker = AsyncWorker(self.client, ["test"], concurrency=concurrency, on_error=lambda *_: None)

                if mode == "async-async":
                    @worker.handler("set")
                    async def h_set_a(v: int, ctx: AsyncContext) -> int:
                        nonlocal done_count
                        if base_tag.get() != "from-start":
                            leaks.append(f"base:{v}:{base_tag.get()}")
                        tenant.set(f"job-{v}")
                        done_count += 1
                        if done_count == total:
                            all_done.set()
                        return v

                    @worker.handler("read")
                    async def h_read_a(v: int, ctx: AsyncContext) -> str:
                        nonlocal done_count
                        if base_tag.get() != "from-start":
                            leaks.append(f"base:{v}:{base_tag.get()}")
                        got = tenant.get()
                        if got != "clean":
                            leaks.append(f"{v}:{got}")
                        done_count += 1
                        if done_count == total:
                            all_done.set()
                        return got
                else:
                    @worker.handler("set")
                    def h_set_s(v: int, ctx: Context) -> int:
                        nonlocal done_count
                        if base_tag.get() != "from-start":
                            leaks.append(f"base:{v}:{base_tag.get()}")
                        tenant.set(f"job-{v}")
                        done_count += 1
                        return v

                    @worker.handler("read")
                    def h_read_s(v: int, ctx: Context) -> str:
                        nonlocal done_count
                        if base_tag.get() != "from-start":
                            leaks.append(f"base:{v}:{base_tag.get()}")
                        got = tenant.get()
                        if got != "clean":
                            leaks.append(f"{v}:{got}")
                        done_count += 1
                        return got

                await worker.start()
                base_tag.reset(tag_tok)
                if mode == "async-async":
                    await asyncio.wait_for(all_done.wait(), timeout=5)
                else:
                    deadline = time.monotonic() + 5
                    while done_count < total and time.monotonic() < deadline:
                        await asyncio.sleep(0.01)
                await worker.stop(2)
                self.assertEqual(done_count, total)
                self.assertEqual(leaks, [])

        # Also check AsyncClient concurrent enqueue batcher does not leak caller ContextVars.
        seen_in_http: list[str] = []

        async def enqueue_reply(req: web.Request) -> web.Response:
            body = self.bodies[-1]
            if req.path == "/v1/jobs/batch":
                return web.json_response({"jobs": [{"id": f"j-{i}", "duplicate": False} for i, _ in enumerate(body["jobs"])]}, status=201)
            return web.json_response({"id": "j-0", "duplicate": False}, status=201)

        self.reply = enqueue_reply
        orig_request = self.client._http.request

        async def spy_request(*args: Any, **kwargs: Any) -> dict[str, Any]:
            seen_in_http.append(tenant.get())
            return await orig_request(*args, **kwargs)

        async def add_with_tenant(name: str) -> str:
            tenant.set(name)
            await self.client.enqueue("q", name)
            return tenant.get()

        with patch.object(self.client._http, "request", side_effect=spy_request):
            after = await asyncio.gather(*(add_with_tenant(f"t-{i}") for i in range(8)))
        self.assertEqual(after, [f"t-{i}" for i in range(8)])
        self.assertTrue(seen_in_http)
        self.assertEqual(seen_in_http, ["clean"] * len(seen_in_http))

    async def test_error_callbacks_and_returned_coroutines_see_the_context_of_start(self) -> None:
        tag: ContextVar[str] = ContextVar("start_tag", default="unset")
        names: list[str] = []

        async def reply(req: web.Request) -> web.Response:
            if req.path == "/v1/claim":
                jobs, names[:] = [{**claim(i), "name": n} for i, n in enumerate(names)], []
                return web.json_response({"jobs": jobs})
            if req.path == "/v1/complete":
                body, results = self.bodies[-1], []
                for job in body["jobs"]:
                    code = {"refused": "invalid", "lost": "lease_lost"}.get(job["result"])
                    results.append({"ok": False, "code": code, "message": "no"} if code else {"ok": True})
                # A refill that can't be read is reported too.
                return web.json_response({"results": results} | ({"jobs": [{"id": 1}]} if "claim" in body else {}))
            return refused("not_found", 404) if req.path == "/v1/next" else web.json_response({"state": "failed"})

        def add_handlers(worker: AsyncWorker | Worker, seen: list[tuple[str, str]]) -> None:
            def raises(v: int, ctx: Context) -> None:
                raise ValueError("no")

            async def later() -> str:
                seen.append(("coroutine", tag.get()))
                return "ok"

            worker.handler("raises")(raises)
            worker.handler("unencodable")(lambda v, ctx: object())
            worker.handler("refused")(lambda v, ctx: "refused")
            worker.handler("lost")(lambda v, ctx: "lost")
            if isinstance(worker, AsyncWorker):
                worker.handler("coroutine")(lambda v, ctx: later())

        self.reply = reply
        for threads in (False, True):
            with self.subTest(threads=threads):
                names[:] = ["raises", "unencodable", "refused", "lost"] + ([] if threads else ["coroutine"])
                expected = set(names) | {"refill"}
                seen: list[tuple[str, str]] = []
                by_id = {claim(i)["id"]: name for i, name in enumerate(names)}

                def on_error(error: Exception, job: Any, seen: list[tuple[str, str]] = seen, by_id: Any = by_id) -> None:
                    seen.append((by_id[job.id] if job else "refill", tag.get()))

                def all_seen(seen: list[tuple[str, str]] = seen, expected: set[str] = expected) -> bool:
                    return expected <= {name for name, _ in seen}

                token = tag.set("from-start")
                if threads:
                    def run() -> None:
                        tag.set("from-start")
                        with Client(self.url, token="test", retries=0) as c:
                            worker = Worker(c, ["test"], concurrency=4, on_error=on_error)
                            add_handlers(worker, seen)
                            worker.start()
                            deadline = time.monotonic() + 5
                            while not all_seen() and time.monotonic() < deadline:
                                time.sleep(0.01)
                            worker.stop(1)
                    await asyncio.to_thread(run)
                else:
                    aworker = AsyncWorker(self.client, ["test"], concurrency=5, on_error=on_error)
                    add_handlers(aworker, seen)
                    await aworker.start()
                    tag.reset(token)
                    deadline = time.monotonic() + 5
                    while not all_seen() and time.monotonic() < deadline:
                        await asyncio.sleep(0.01)
                    await aworker.stop(1)
                self.assertTrue(all_seen(), seen)
                self.assertEqual({value for _, value in seen}, {"from-start"}, seen)

    async def test_sync_worker_contextvars_do_not_leak(self) -> None:
        tenant: ContextVar[str] = ContextVar("sync_tenant", default="clean")
        total = 40

        for concurrency in (1, 4):
            with self.subTest(concurrency=concurrency):
                seq = 0
                leaks: list[str] = []
                done_count = 0
                lock = threading.Lock()
                all_done = threading.Event()

                def next_jobs(limit: int) -> list[dict[str, object]]:
                    nonlocal seq
                    out: list[dict[str, object]] = []
                    for _ in range(min(limit, total - seq)):
                        seq += 1
                        c = claim(seq)
                        c["name"] = "set" if seq % 2 == 1 else "read"
                        c["payload"] = seq
                        out.append(c)
                    return out

                async def reply(req: web.Request) -> web.Response:
                    if req.path == "/v1/next":
                        return refused("not_found", 404)
                    if req.path == "/v1/claim":
                        return web.json_response({"jobs": next_jobs(self.bodies[-1]["limit"])})
                    if req.path == "/v1/complete":
                        body = self.bodies[-1]
                        resp: dict[str, object] = {"results": [{"ok": True} for _ in body["jobs"]]}
                        if "claim" in body:
                            resp["jobs"] = next_jobs(body["claim"]["limit"])
                        return web.json_response(resp)
                    return web.json_response({"ok": True})

                self.reply = reply

                def run_threaded() -> None:
                    with Client(self.url, token="test", retries=0) as c:
                        w = Worker(c, ["test"], concurrency=concurrency, on_error=lambda *_: None)

                        @w.handler("set")
                        def h_set(v: int, ctx: Context) -> int:
                            nonlocal done_count
                            tenant.set(f"job-{v}")
                            with lock:
                                done_count += 1
                                if done_count == total:
                                    all_done.set()
                            return v

                        @w.handler("read")
                        def h_read(v: int, ctx: Context) -> str:
                            nonlocal done_count
                            got = tenant.get()
                            with lock:
                                if got != "clean":
                                    leaks.append(f"{v}:{got}")
                                done_count += 1
                                if done_count == total:
                                    all_done.set()
                            return got

                        w.start()
                        self.assertTrue(all_done.wait(5))
                        w.stop(2)

                await asyncio.to_thread(run_threaded)
                self.assertEqual(done_count, total)
                self.assertEqual(leaks, [])

    async def test_started_worker_exits_without_stop(self) -> None:
        served = False

        async def reply(req: web.Request) -> web.Response:
            nonlocal served
            if req.path == "/v1/next":
                return refused("not_found", 404)
            if req.path == "/v1/claim":
                if not served:
                    served = True
                    return web.json_response({"jobs": [claim(1)]})
                return web.json_response({"jobs": []})
            if req.path == "/v1/complete":
                return web.json_response({"results": [{"ok": True}]})
            return web.json_response({"ok": True})

        self.reply = reply
        script = (
            "import sys, threading\n"
            "from systole_client import Client, Worker\n"
            "url, mode = sys.argv[1], sys.argv[2]\n"
            "done = threading.Event()\n"
            "c = Client(url, token='test', retries=0)\n"
            "w = Worker(c, ['test'], concurrency=2, on_error=lambda *_: None)\n"
            "@w.handler('test')\n"
            "def handle(v, ctx):\n"
            "    done.set()\n"
            "    return v\n"
            "w.start()\n"
            "assert done.wait(5)\n"
            "if mode == 'sysexit':\n"
            "    raise SystemExit(1)\n"
        )
        env = dict(os.environ)
        src_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src"))
        env["PYTHONPATH"] = src_dir + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
        for mode, expected_rc in (("return", 0), ("sysexit", 1)):
            with self.subTest(mode=mode):
                served = False
                proc = await asyncio.to_thread(
                    subprocess.run,
                    [sys.executable, "-c", script, self.url, mode],
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=5,
                )
                self.assertEqual(proc.returncode, expected_rc, proc.stderr)

    async def test_threaded_slow_enqueue_does_not_block_other_threads(self) -> None:
        release_slow = asyncio.Event()
        slow_started = asyncio.Event()

        async def reply(req: web.Request) -> web.Response:
            body = self.bodies[-1]
            jobs = body["jobs"] if req.path == "/v1/jobs/batch" else [body]
            if any(j.get("payload") == "slow" for j in jobs):
                slow_started.set()
                await release_slow.wait()
            if req.path == "/v1/jobs/batch":
                return web.json_response(
                    {"jobs": [{"id": f"id-{j['payload']}", "duplicate": False} for j in jobs]}, status=201
                )
            return web.json_response({"id": f"id-{jobs[0]['payload']}", "duplicate": False}, status=201)

        self.reply = reply
        times: dict[str, float] = {}
        results: dict[str, Enqueued] = {}

        def run_threads() -> None:
            with Client(self.url, token="test", retries=0, timeout=5) as c:
                def add(name: str) -> None:
                    t0 = time.monotonic()
                    results[name] = c.enqueue("q", name)
                    times[name] = time.monotonic() - t0

                t_slow = threading.Thread(target=add, args=("slow",))
                t_slow.start()
                # Wait until the slow request is in flight on the server.
                deadline = time.monotonic() + 3
                while not slow_started.is_set() and time.monotonic() < deadline:
                    time.sleep(0.01)
                self.assertTrue(slow_started.is_set())

                t1 = threading.Thread(target=add, args=("fast1",))
                t1.start()
                t1.join(timeout=1.0)
                self.assertFalse(t1.is_alive(), "fast1 blocked behind slow enqueue")

                t2 = threading.Thread(target=add, args=("fast2",))
                t2.start()
                t2.join(timeout=1.0)
                self.assertFalse(t2.is_alive(), "fast2 blocked behind slow enqueue")

                loop.call_soon_threadsafe(release_slow.set)
                t_slow.join(timeout=3.0)
                self.assertFalse(t_slow.is_alive())

        loop = asyncio.get_running_loop()
        await asyncio.to_thread(run_threads)
        self.assertLess(times["fast1"], 0.5)
        self.assertLess(times["fast2"], 0.5)
        self.assertEqual(results["fast1"], Enqueued("id-fast1", False))
        self.assertEqual(results["fast2"], Enqueued("id-fast2", False))
        self.assertEqual(results["slow"], Enqueued("id-slow", False))

    async def test_threaded_enqueue_signal_and_wake_exception_safety(self) -> None:
        async def reply(req: web.Request) -> web.Response:
            body = self.bodies[-1]
            if req.path == "/v1/jobs/batch":
                return web.json_response(
                    {"jobs": [{"id": f"id-{j['payload']}", "duplicate": False} for j in body["jobs"]]}, status=201
                )
            return web.json_response({"id": f"id-{body['payload']}", "duplicate": False}, status=201)

        self.reply = reply

        def run_checks() -> None:
            with Client(self.url, token="test", retries=0) as c:
                # 1. Inject KeyboardInterrupt inside call_soon_threadsafe: wake flag must NOT stick.
                orig_wake = c._loop.call_soon_threadsafe
                fired = False

                def fail_once(*args: Any, **kwargs: Any) -> Any:
                    nonlocal fired
                    if not fired:
                        fired = True
                        raise KeyboardInterrupt("injected wake failure")
                    return orig_wake(*args, **kwargs)

                with patch.object(c._loop, "call_soon_threadsafe", side_effect=fail_once):
                    with self.assertRaises(KeyboardInterrupt):
                        c.enqueue("q", "aborted-wake")
                # Other threads (and this one) must still wake and enqueue cleanly.
                other_res: list[Enqueued] = []
                t = threading.Thread(target=lambda: other_res.append(c.enqueue("q", "after-wake-fail")))
                t.start()
                t.join(timeout=2.0)
                self.assertFalse(t.is_alive(), "other thread hung after call_soon_threadsafe exception")
                self.assertEqual(other_res, [Enqueued("id-after-wake-fail", False)])

                # 2. Inject KeyboardInterrupt after queuing and before lock.acquire():
                #    the thread's lock must be replaced so later calls never see stale release / None.
                class InterruptAfterAppend(deque):  # type: ignore[type-arg]
                    def __init__(self) -> None:
                        super().__init__()
                        self.armed = True

                    def append(self, item: Any) -> None:
                        super().append(item)
                        if self.armed:
                            self.armed = False
                            raise KeyboardInterrupt("injected between append and acquire")

                c._enqueue_queues = (InterruptAfterAppend(), c._enqueue_queues[1])
                with self.assertRaises(KeyboardInterrupt):
                    c.enqueue("q", "interrupted")
                # It was queued, so it goes out without waiting for the next call.
                deadline = time.monotonic() + 0.9
                while not any(b.get("payload") == "interrupted" for b in self.bodies) and time.monotonic() < deadline:
                    time.sleep(0.01)
                self.assertTrue(any(b.get("payload") == "interrupted" for b in self.bodies))
                # Subsequent calls on this exact same thread must wait for their own answers.
                for i in range(4):
                    ans = c.enqueue("q", f"ok-{i}")
                    self.assertEqual(ans, Enqueued(f"id-ok-{i}", False))

        await asyncio.to_thread(run_checks)

    async def test_timed_out_stop_with_stuck_sync_handler_reports_once_and_clears_running(self) -> None:
        served = False
        started = threading.Event()
        release = threading.Event()
        errors: list[tuple[Exception, object]] = []

        async def reply(req: web.Request) -> web.Response:
            nonlocal served
            if req.path == "/v1/next":
                return refused("not_found", 404)
            if req.path == "/v1/claim":
                if not served:
                    served = True
                    return web.json_response({"jobs": [claim(1)]})
                return web.json_response({"jobs": []})
            return web.json_response({"ok": True})

        self.reply = reply
        worker = AsyncWorker(
            self.client,
            ["test"],
            concurrency=1,
            on_error=lambda err, job: errors.append((err, job)),
        )

        @worker.handler("test")
        def stuck(v: int, ctx: Context) -> int:
            started.set()
            release.wait(5)
            return v

        await worker.start()
        await asyncio.to_thread(started.wait, 5)
        self.assertTrue(started.is_set())
        await worker.stop(0.1)
        self.assertEqual(worker.running, 0)
        self.assertEqual(len(errors), 1)
        self.assertIsInstance(errors[0][0], WorkerStoppedError)
        # Unblock the stuck sync handler and give the loop a turn: must NOT report a second time.
        release.set()
        await asyncio.sleep(0.1)
        self.assertEqual(worker.running, 0)
        self.assertEqual(len(errors), 1)

    async def test_sync_handlers_run_concurrently_above_one_thread(self) -> None:
        served = False
        barrier = threading.Barrier(2, timeout=2.0)
        results: list[int] = []

        async def reply(req: web.Request) -> web.Response:
            nonlocal served
            if req.path == "/v1/next":
                return refused("not_found", 404)
            if req.path == "/v1/claim":
                if not served:
                    served = True
                    return web.json_response({"jobs": [claim(1), claim(2)]})
                return web.json_response({"jobs": []})
            if req.path == "/v1/complete":
                return web.json_response({"results": [{"ok": True} for _ in self.bodies[-1]["jobs"]]})
            return web.json_response({"ok": True})

        self.reply = reply
        done = asyncio.Event()
        worker = AsyncWorker(self.client, ["test"], concurrency=2, on_error=lambda *_: None)

        @worker.handler("test")
        def two_at_once(v: int, ctx: Context) -> int:
            barrier.wait()
            results.append(v)
            if len(results) == 2:
                loop.call_soon_threadsafe(done.set)
            return v

        loop = asyncio.get_running_loop()
        await worker.start()
        await asyncio.wait_for(done.wait(), timeout=3)
        await worker.stop(2)
        self.assertEqual(sorted(results), [1, 2])

    async def test_sync_fast_path_skips_complete_when_cancelled(self) -> None:
        served = False
        started = threading.Event()
        cancelled_sent = threading.Event()
        completes = 0

        async def reply(req: web.Request) -> web.Response:
            nonlocal served, completes
            if req.path == "/v1/next":
                return refused("not_found", 404)
            if req.path == "/v1/claim":
                if not served:
                    served = True
                    c = claim(1)
                    c["lease_until"] = int(time.time() * 1000) + 1200
                    return web.json_response({"jobs": [c]})
                return web.json_response({"jobs": []})
            if req.path.endswith("/heartbeat"):
                cancelled_sent.set()
                return web.json_response({"cancelled": True})
            if req.path == "/v1/complete" or req.path.endswith("/complete"):
                completes += 1
                return web.json_response({"results": [{"ok": True}]})
            return web.json_response({"ok": True})

        self.reply = reply
        finished = threading.Event()
        worker = AsyncWorker(self.client, ["test"], concurrency=1, lease_ms=1000, on_error=lambda *_: None)

        @worker.handler("test")
        def handle(v: int, ctx: Context) -> str:
            started.set()
            # Wait until heartbeat delivers cancellation, then return normally without raising.
            cancelled_sent.wait(3)
            time.sleep(0.05)
            finished.set()
            return "should-not-complete"

        await worker.start()
        await asyncio.to_thread(finished.wait, 4)
        await asyncio.sleep(0.1)
        await worker.stop(2)
        self.assertTrue(cancelled_sent.is_set())
        self.assertEqual(completes, 0, "fast path completed a cancelled job")

    async def test_non_repeatable_request_is_not_retried_after_timeout(self) -> None:
        async def reply(req: web.Request) -> web.Response:
            if self.calls[req.path] == 1:
                await asyncio.sleep(0.4)
            return web.json_response({"id": "1", "duplicate": False}, status=201)

        self.reply = reply
        async with AsyncClient(self.url, token="test", timeout=0.08, retries=2) as client:
            with self.assertRaises(SystoleError) as caught:
                await client.enqueue("q", 1)
            self.assertEqual(caught.exception.code, "network")
            self.assertTrue(caught.exception.outcome_unknown)
            self.assertEqual(self.calls["/v1/jobs"], 1)


class Units(unittest.IsolatedAsyncioTestCase):
    def test_token_controls(self) -> None:
        for token in ("test\n", "test\t", "test\x7f", "test\x85"):
            with self.subTest(token=token), self.assertRaisesRegex(ValueError, "token"):
                AsyncClient(token=token)
        # Non-ASCII tokens remain accepted in Python (matching 0.4.0).
        AsyncClient(token="tokén")
        with patch.dict(os.environ, SYSTOLE_TOKEN="test\r"), self.assertRaises(ValueError):
            Client()

    def test_public_errors_round_trip(self) -> None:
        errors = (
            SystoleError("conflict", "already finished", 409),
            SystoleError("network", "lost reply"),
            JobError("bad input", retry=False, retry_in_ms=5),
            LeaseLostError("expired"),
            JobCancelledError("cancelled"),
            WorkerStoppedError("stopped"),
            SwallowedParkError("parked"),
            WebhookVerificationError("bad signature"),
        )
        for error in errors:
            with self.subTest(error=error):
                for restored in (pickle.loads(pickle.dumps(error)), copy.copy(error), copy.deepcopy(error)):
                    self.assertIs(type(restored), type(error))
                    self.assertEqual((str(restored), vars(restored)), (str(error), vars(error)))

    async def test_event_boundaries(self) -> None:
        data = ': hi\r\nevent: ready\r\ndata: {"queue":\r\ndata: "é"}\r\n\r\ndata: ?\n\nevent: refresh\ndata: {}\n\n'.encode()
        for size in range(1, len(data) + 1):

            async def chunks() -> AsyncIterator[bytes]:
                for i in range(0, len(data), size):
                    yield data[i : i + size]

            events = [item async for item in parse_events(chunks())]
            self.assertEqual(events, [("ready", {"queue": "é"}), ("refresh", {})])

    async def test_event_data_limit(self) -> None:
        line = b"data: " + b"x" * (16 * 1024) + b"\n"

        async def ok_chunks() -> AsyncIterator[bytes]:
            for _ in range(8):
                yield b'event: ready\ndata: {"queue":"mail"}\n\n'

        self.assertEqual(len([item async for item in parse_events(ok_chunks())]), 8)

        async def huge_chunks() -> AsyncIterator[bytes]:
            for _ in range(5):
                yield line

        with self.assertRaises(SystoleError) as caught:
            _ = [item async for item in parse_events(huge_chunks())]
        self.assertEqual(caught.exception.code, "unexpected_response")

    def test_webhook(self) -> None:
        body = '{"id":"1","queue":"q","name":"mail","attempt":1,"payload":"é"}'.encode()
        secret = "whsec_" + base64.b64encode(b"test key").decode()

        def sign(offset: int = 0, job_id: str = "1") -> dict[str, str]:
            timestamp = str(int(time.time()) + offset)
            digest = hmac.digest(b"test key", f"{job_id}.{timestamp}.".encode() + body, "sha256")
            return {
                "Webhook-ID": job_id,
                "webhook-timestamp": timestamp,
                "webhook-signature": "v1,invalid v1," + base64.b64encode(digest).decode(),
            }

        self.assertEqual(verify_webhook(["whsec_b2xk", secret], sign(), body).payload, "é")
        self.assertIsNone(verify_webhook(secret, sign(), body).traceparent)
        trace = "4bf92f3577b34da6a3ce929d0e0e4736"
        for sent, good in [
            (f"00-{trace}-00f067aa0ba902b7-01", True),
            (f"cc-{trace}-00f067aa0ba902b7-01-later~", True),
            (f"00-{trace}-00f067aa0ba902b7-01-later", False),
            (f"00-{trace}-00f067aa0ba902b7-01\n", False),
            (f"00-{trace.upper()}-00f067aa0ba902b7-01", False),
            (f"ff-{trace}-00f067aa0ba902b7-01", False),
            (f"00-{'0' * 32}-00f067aa0ba902b7-01", False),
            (f"00-{trace}-{'0' * 16}-01", False),
            (f"cc-{trace}-00f067aa0ba902b7-01-{'x' * 145}", False),
        ]:
            job = verify_webhook(secret, {**sign(), "Traceparent": sent}, body)
            self.assertEqual(job.traceparent, sent if good else None, sent)
        for headers, raw in [
            (sign(-500), body),
            (sign(500), body),
            (sign(), body + b" "),
            (sign(0, "2"), body),
            ({}, body),
        ]:
            with self.assertRaises(WebhookVerificationError):
                verify_webhook(secret, headers, raw)

    async def test_worker_refill_and_waiting_claim_fallback(self) -> None:
        # Verify combined complete+claim refill falls back on 400 invalid and /v1/next falls back on 404.
        calls: Counter[str] = Counter()
        refill_attempts = 0
        next_attempts = 0
        done = asyncio.Event()
        seen: list[int] = []

        async def route(req: web.Request) -> web.StreamResponse:
            nonlocal refill_attempts, next_attempts
            calls[req.path] += 1
            if req.path == "/v1/events":
                resp = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
                await resp.prepare(req)
                await resp.write(b": hi\n\n")
                await done.wait()
                return resp
            body = await req.json()
            if req.path == "/v1/next":
                next_attempts += 1
                return refused("not_found", 404)
            if req.path == "/v1/claim":
                n = calls["/v1/claim"]
                return web.json_response({"jobs": [claim(n)] if n <= 2 else []})
            if req.path == "/v1/complete":
                if "claim" in body:
                    refill_attempts += 1
                    return refused("invalid", 400)
                return web.json_response({"results": [{"ok": True} for _ in body["jobs"]]})
            return refused("not_found", 404)

        app = web.Application()
        app.router.add_route("*", "/{path:.*}", route)
        srv = TestServer(app)
        await srv.start_server()
        try:
            async with AsyncClient(str(srv.make_url("/")), token="test") as client:
                worker = AsyncWorker(client, ["test"], concurrency=1)

                @worker.handler("test")
                async def handle(value: int, ctx: AsyncContext) -> int:
                    seen.append(value)
                    if len(seen) == 2:
                        done.set()
                    return value

                async with worker:
                    await asyncio.wait_for(done.wait(), 5)
                    await asyncio.sleep(0.05)
                self.assertEqual(seen, [1, 2])
                self.assertEqual(refill_attempts, 1)
                self.assertLessEqual(next_attempts, 1)
        finally:
            await srv.close()

    async def test_malformed_answers_become_systole_error(self) -> None:
        # Malformed HTTP answers must become SystoleError (never crash callers or workers),
        # and chunked SSE errors on open connections must report the real HTTP error.
        mode = ""

        async def handle_tcp(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            try:
                await reader.readuntil(b"\r\n\r\n")
                if mode == "dup-cl-diff":
                    writer.write(b'HTTP/1.1 200 OK\r\nContent-Length: 11\r\nContent-Length: 12\r\n\r\n{"ok":true} ')
                elif mode == "bad-cl":
                    writer.write(b'HTTP/1.1 200 OK\r\nContent-Length: 11x\r\nConnection: close\r\n\r\n{"ok":true}')
                elif mode == "huge-cl":
                    writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: " + b"9" * 5000 + b"\r\n\r\n{}")
                elif mode == "bad-chunk":
                    writer.write(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n+5\r\nhello\r\n0\r\n\r\n")
                elif mode == "bad-chunk-sse":
                    writer.write(
                        b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n"
                        b"+5\r\n: hi\n\r\n"
                    )
                elif mode == "sse-chunked-error":
                    body = b'{"error":{"code":"unauthorized","message":"bad tok"}}'
                    writer.write(
                        f"HTTP/1.1 401 Unauthorized\r\nTransfer-Encoding: chunked\r\n\r\n{len(body):x}\r\n".encode()
                        + body
                        + b"\r\n0\r\n\r\n"
                    )
                    await writer.drain()
                    await asyncio.sleep(2.0)
                await writer.drain()
            except (ConnectionResetError, BrokenPipeError):
                pass
            finally:
                writer.close()

        srv = await asyncio.start_server(handle_tcp, "127.0.0.1", 0)
        port = srv.sockets[0].getsockname()[1]
        try:
            async with AsyncClient(f"http://127.0.0.1:{port}", token="test", retries=0, timeout=1.0) as client:
                for bad_mode in ("dup-cl-diff", "bad-cl", "huge-cl", "bad-chunk"):
                    mode = bad_mode
                    with self.subTest(mode=bad_mode), self.assertRaises(SystoleError) as err:
                        await client.list_queues()
                    self.assertEqual(err.exception.code, "network")

                mode = "bad-chunk-sse"
                with self.assertRaises(SystoleError) as err:
                    async for _ in client._http.events(["q"]):
                        pass
                self.assertEqual(err.exception.code, "network")

                mode = "sse-chunked-error"
                with self.assertRaises(SystoleError) as err:
                    async for _ in client._http.events(["q"]):
                        pass
                self.assertEqual(err.exception.code, "unauthorized")
                self.assertIn("bad tok", str(err.exception))
        finally:
            srv.close()
            await srv.wait_closed()

    async def test_merged_enqueue_splits_forbidden(self) -> None:
        async def route(req: web.Request) -> web.StreamResponse:
            body = await req.json()
            if req.path == "/v1/jobs/batch":
                if any(j["queue"] == "b" for j in body["jobs"]):
                    return refused("forbidden", 403)
                return web.json_response(
                    {"jobs": [{"id": f"id-{j['payload']}", "duplicate": False} for j in body["jobs"]]}, status=201
                )
            if body["queue"] == "b":
                return refused("forbidden", 403)
            return web.json_response({"id": f"id-{body['payload']}", "duplicate": False}, status=201)

        app = web.Application()
        app.router.add_route("*", "/{path:.*}", route)
        srv = TestServer(app)
        await srv.start_server()
        try:
            async with AsyncClient(str(srv.make_url("/")), token="test", retries=0) as client:
                a1, b, a2 = await asyncio.gather(
                    client.enqueue("a", payload="1"),
                    client.enqueue("b", payload="2"),
                    client.enqueue("a", payload="3"),
                    return_exceptions=True,
                )
                self.assertEqual(a1, Enqueued("id-1", False))
                self.assertIsInstance(b, SystoleError)
                assert isinstance(b, SystoleError)
                self.assertEqual(b.code, "forbidden")
                self.assertEqual(a2, Enqueued("id-3", False))
        finally:
            await srv.close()

    async def test_silent_heartbeat_expires_on_time_not_late(self) -> None:
        # Point C: lease expiry must fire at lease end (~1.0 s), not 10% late (~1.1 s) when heartbeats hang.
        lost_at: list[float] = []
        started_at: list[float] = []
        done = asyncio.Event()
        hang = asyncio.Event()
        served = 0

        async def route(req: web.Request) -> web.StreamResponse:
            nonlocal served
            if req.path.startswith("/v1/events"):
                resp = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
                await resp.prepare(req)
                await resp.write(b": hi\n\n")
                await done.wait()
                return resp
            if req.path == "/v1/next":
                return refused("not_found", 404)
            if req.path == "/v1/claim":
                served += 1
                return web.json_response({"jobs": [claim(1)] if served == 1 else []})
            if req.path.endswith("/heartbeat"):
                await hang.wait()
                return web.json_response({"cancelled": False})
            return web.json_response({"ok": True})

        app = web.Application()
        app.router.add_route("*", "/{path:.*}", route)
        srv = TestServer(app)
        await srv.start_server()
        try:
            async with AsyncClient(str(srv.make_url("/")), token="test", retries=0) as client:
                worker = AsyncWorker(client, ["test"], concurrency=1, lease_ms=3000)

                @worker.handler("test")
                async def handle(value: int, ctx: AsyncContext) -> int:
                    started_at.append(asyncio.get_running_loop().time())
                    try:
                        await ctx.wait_cancelled()
                    finally:
                        lost_at.append(asyncio.get_running_loop().time())
                        done.set()
                    return value

                async with worker:
                    await asyncio.wait_for(done.wait(), 5.0)
                    hang.set()
                elapsed = lost_at[0] - started_at[0]
                self.assertLess(elapsed, 3.2, f"expected lease expiry near 3.0 s, took {elapsed:.3f} s")
        finally:
            hang.set()
            await srv.close()

    async def test_progress_during_unanswered_heartbeat_no_hot_loop(self) -> None:
        # P1: ctx.progress() moves expires while a timer heartbeat is out; _tick_leases must not spin.
        done = asyncio.Event()
        hang = asyncio.Event()
        served = 0
        progress_seen = asyncio.Event()

        async def route(req: web.Request) -> web.StreamResponse:
            nonlocal served
            if req.path.startswith("/v1/events"):
                resp = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
                await resp.prepare(req)
                await resp.write(b": hi\n\n")
                await done.wait()
                return resp
            if req.path == "/v1/next":
                return refused("not_found", 404)
            if req.path == "/v1/claim":
                served += 1
                return web.json_response({"jobs": [claim(1)] if served == 1 else []})
            if req.path.endswith("/heartbeat"):
                body = await req.json()
                if "progress" in body:
                    progress_seen.set()
                    return web.json_response({"cancelled": False})
                await hang.wait()
                return web.json_response({"cancelled": False})
            if req.path == "/v1/complete":
                body = await req.json()
                return web.json_response({"results": [{"ok": True} for _ in body["jobs"]]})
            return web.json_response({"ok": True})

        app = web.Application()
        app.router.add_route("*", "/{path:.*}", route)
        srv = TestServer(app)
        await srv.start_server()
        try:
            async with AsyncClient(str(srv.make_url("/")), token="test", retries=0) as client:
                worker = AsyncWorker(client, ["test"], concurrency=1, lease_ms=3000)
                ticks = 0
                orig_tick = worker._tick_leases

                def count_ticks() -> None:
                    nonlocal ticks
                    ticks += 1
                    orig_tick()

                worker._tick_leases = count_ticks  # type: ignore[method-assign]

                @worker.handler("test")
                async def handle(value: int, ctx: AsyncContext) -> int:
                    await asyncio.sleep(2.5)
                    await ctx.progress(1)
                    await asyncio.sleep(0.7)
                    done.set()
                    return value

                async with worker:
                    await asyncio.wait_for(done.wait(), 6.0)
                    hang.set()
                self.assertTrue(progress_seen.is_set())
                self.assertLess(ticks, 25, f"lease timer spun hot: {ticks} ticks")
        finally:
            hang.set()
            done.set()
            await srv.close()

    async def test_unreadable_refill_reported_and_p6_refill_lease_overload_stop_wait(self) -> None:
        # P4 (unreadable refill reported via on_error without failing saved completion)
        # + P6 (refill lease counted from asked; /v1/next not retried immediately after overloaded;
        #       failed /v1/next during stop returns early without reporting error or sleeping).
        # 1. Unreadable refill answer: saved completion succeeds once, on_error receives unexpected_response.
        completes = 0
        errors1: list[tuple[Exception, object]] = []
        done1 = asyncio.Event()
        served1 = 0

        async def route1(req: web.Request) -> web.StreamResponse:
            nonlocal completes, served1
            if req.path.startswith("/v1/events"):
                resp = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
                await resp.prepare(req)
                await resp.write(b": hi\n\n")
                await done1.wait()
                return resp
            if req.path == "/v1/next":
                return refused("not_found", 404)
            if req.path == "/v1/claim":
                served1 += 1
                return web.json_response({"jobs": [claim(1)] if served1 == 1 else []})
            if req.path == "/v1/complete":
                completes += 1
                return web.json_response({"results": [{"ok": True}], "jobs": [{"id": 12345}]})
            return web.json_response({"ok": True})

        app1 = web.Application()
        app1.router.add_route("*", "/{path:.*}", route1)
        srv1 = TestServer(app1)
        await srv1.start_server()
        try:
            async with AsyncClient(str(srv1.make_url("/")), token="test", retries=0) as client:
                worker = AsyncWorker(client, ["test"], concurrency=1, on_error=lambda e, j: errors1.append((e, j)))

                @worker.handler("test")
                async def h1(v: int, ctx: AsyncContext) -> int:
                    return v

                async with worker:
                    await asyncio.sleep(0.25)
                done1.set()
            self.assertEqual(completes, 1, "saved completion must not retry on bad refill")
            self.assertTrue(any(j is None and isinstance(e, SystoleError) and e.code == "unexpected_response" for e, j in errors1))
            self.assertTrue(all(j is None for _, j in errors1))
        finally:
            done1.set()
            await srv1.close()

        # 2. Refill lease counted from asked (not from answer): slow complete+refill (~0.75 s on 2.0 s lease).
        done2 = asyncio.Event()
        hang2 = asyncio.Event()
        served2 = 0
        refill_elapsed: list[float] = []

        async def route2(req: web.Request) -> web.StreamResponse:
            nonlocal served2
            if req.path.startswith("/v1/events"):
                resp = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
                await resp.prepare(req)
                await resp.write(b": hi\n\n")
                await done2.wait()
                return resp
            if req.path == "/v1/next":
                return refused("not_found", 404)
            if req.path == "/v1/claim":
                served2 += 1
                return web.json_response({"jobs": [claim(1)] if served2 == 1 else []})
            if req.path == "/v1/complete":
                body = await req.json()
                if "claim" in body and served2 == 1:
                    served2 += 1
                    await asyncio.sleep(0.75)
                    return web.json_response({"results": [{"ok": True}], "jobs": [claim(2)]})
                return web.json_response({"results": [{"ok": True}]})
            if req.path.endswith("/heartbeat"):
                await hang2.wait()
                return web.json_response({"cancelled": False})
            return web.json_response({"ok": True})

        app2 = web.Application()
        app2.router.add_route("*", "/{path:.*}", route2)
        srv2 = TestServer(app2)
        await srv2.start_server()
        try:
            async with AsyncClient(str(srv2.make_url("/")), token="test", retries=0) as client:
                worker = AsyncWorker(client, ["test"], concurrency=1, lease_ms=2000)

                @worker.handler("test")
                async def h2(v: int, ctx: AsyncContext) -> int:
                    if v == 1:
                        return 1
                    t0 = asyncio.get_running_loop().time()
                    await ctx.wait_cancelled()
                    refill_elapsed.append(asyncio.get_running_loop().time() - t0)
                    done2.set()
                    return 2

                async with worker:
                    await asyncio.wait_for(done2.wait(), 4.0)
                    hang2.set()
            self.assertEqual(len(refill_elapsed), 1)
            self.assertLess(refill_elapsed[0], 1.6, f"refill lease must count from asked, not answer ({refill_elapsed[0]:.3f} s)")
        finally:
            hang2.set()
            done2.set()
            await srv2.close()

        # 3. Overloaded /v1/next backs off (not retried immediately); failed /v1/next during stop returns early.
        next_calls = 0
        claim_calls = 0
        done3 = asyncio.Event()
        overloaded_once = asyncio.Event()

        async def route3(req: web.Request) -> web.StreamResponse:
            nonlocal next_calls, claim_calls
            if req.path.startswith("/v1/events"):
                resp = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
                await resp.prepare(req)
                await resp.write(b": hi\n\n")
                await done3.wait()
                return resp
            if req.path == "/v1/next":
                next_calls += 1
                overloaded_once.set()
                return refused("overloaded", 503)
            if req.path == "/v1/claim":
                claim_calls += 1
                return web.json_response({"jobs": []})
            return web.json_response({"ok": True})

        app3 = web.Application()
        app3.router.add_route("*", "/{path:.*}", route3)
        srv3 = TestServer(app3)
        await srv3.start_server()
        try:
            async with AsyncClient(str(srv3.make_url("/")), token="test", retries=0) as client:
                worker = AsyncWorker(client, ["test"], concurrency=1, lease_ms=1000, poll_interval_ms=300)

                @worker.handler("test")
                async def h3(v: int, ctx: AsyncContext) -> int:
                    return v

                async with worker:
                    await asyncio.wait_for(overloaded_once.wait(), 2.0)
                    await asyncio.sleep(0.5)
                done3.set()
            self.assertEqual(next_calls, 1, f"/v1/next must back off after overloaded, saw {next_calls} calls")
            self.assertGreaterEqual(claim_calls, 1)
        finally:
            done3.set()
            await srv3.close()

        # 4. Failed /v1/next during stop returns immediately without reporting error or sleeping.
        in_next = asyncio.Event()
        drop_next = asyncio.Event()
        errors4: list[Exception] = []
        done4 = asyncio.Event()

        async def route4(req: web.Request) -> web.StreamResponse:
            if req.path.startswith("/v1/events"):
                resp = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
                await resp.prepare(req)
                await resp.write(b": hi\n\n")
                await done4.wait()
                return resp
            if req.path == "/v1/claim":
                return web.json_response({"jobs": []})
            if req.path == "/v1/next":
                in_next.set()
                await drop_next.wait()
                assert req.transport is not None
                req.transport.close()
                return web.Response()
            return web.json_response({"ok": True})

        app4 = web.Application()
        app4.router.add_route("*", "/{path:.*}", route4)
        srv4 = TestServer(app4)
        await srv4.start_server()
        try:
            async with AsyncClient(str(srv4.make_url("/")), token="test", retries=0) as client:
                worker = AsyncWorker(client, ["test"], concurrency=1, lease_ms=2000, poll_interval_ms=1000, on_error=lambda e, _: errors4.append(e))

                @worker.handler("test")
                async def h4(v: int, ctx: AsyncContext) -> int:
                    return v

                await worker.start()
                await asyncio.wait_for(in_next.wait(), 2.0)
                t0 = asyncio.get_running_loop().time()
                stop_task = asyncio.create_task(worker.stop(timeout=5))
                await asyncio.sleep(0.02)
                drop_next.set()
                await asyncio.wait_for(stop_task, 1.0)
                dt = asyncio.get_running_loop().time() - t0
                done4.set()
            self.assertEqual(errors4, [], f"failed /v1/next during stop must not report errors: {errors4}")
            self.assertLess(dt, 0.25, f"failed /v1/next during stop must return early, took {dt:.3f} s")
        finally:
            drop_next.set()
            done4.set()
            await srv4.close()

    async def test_connection_cap_and_heartbeat_priority(self) -> None:
        # Cap normal connections at 100, and heartbeats must not starve behind 100 slow requests.
        active = 0
        peak = 0
        all_100 = asyncio.Event()
        release = asyncio.Event()

        async def handle_tcp(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            nonlocal active, peak
            try:
                while True:
                    head = await reader.readuntil(b"\r\n\r\n")
                    line = head.split(b"\r\n", 1)[0]
                    if b"/heartbeat" in line:
                        for h in head.split(b"\r\n")[1:]:
                            if h.lower().startswith(b"content-length:"):
                                n = int(h.split(b":", 1)[1].strip())
                                if n:
                                    await reader.readexactly(n)
                        body = b'{"cancelled":false}'
                        writer.write(f"HTTP/1.1 200 OK\r\nContent-Length: {len(body)}\r\n\r\n".encode() + body)
                        await writer.drain()
                        continue
                    active += 1
                    peak = max(peak, active)
                    if active == 100:
                        all_100.set()
                    await release.wait()
                    active -= 1
                    body = b'{"queues":[]}'
                    writer.write(f"HTTP/1.1 200 OK\r\nContent-Length: {len(body)}\r\n\r\n".encode() + body)
                    await writer.drain()
            except (asyncio.IncompleteReadError, ConnectionResetError, BrokenPipeError):
                pass
            finally:
                writer.close()

        srv = await asyncio.start_server(handle_tcp, "127.0.0.1", 0)
        port = srv.sockets[0].getsockname()[1]
        try:
            async with AsyncClient(f"http://127.0.0.1:{port}", token="test", retries=0, timeout=5.0) as client:
                slow = [asyncio.create_task(client.list_queues()) for _ in range(115)]
                await asyncio.wait_for(all_100.wait(), 3.0)
                await asyncio.sleep(0.05)
                self.assertLessEqual(peak, 100, f"peak concurrent connections exceeded 100: {peak}")
                hb = await asyncio.wait_for(
                    client._http.request("POST", "/v1/jobs/1/heartbeat", b'{"lease":"1.1"}', retries=0, priority=True),
                    1.0,
                )
                self.assertEqual(hb, {"cancelled": False})
                release.set()
                results = await asyncio.gather(*slow)
                self.assertEqual(len(results), 115)
                self.assertLessEqual(peak, 100)
        finally:
            release.set()
            srv.close()
            await srv.wait_closed()

    def test_second_event_loop_raises_clear_error(self) -> None:
        # Using AsyncClient on a second event loop must fail clearly before sending anything.
        import socket as std_socket
        import threading

        calls = 0
        stop = threading.Event()
        lsock = std_socket.socket(std_socket.AF_INET, std_socket.SOCK_STREAM)
        lsock.setsockopt(std_socket.SOL_SOCKET, std_socket.SO_REUSEADDR, 1)
        lsock.bind(("127.0.0.1", 0))
        port = lsock.getsockname()[1]
        lsock.listen(8)
        lsock.settimeout(0.1)

        def handle_conn(conn: std_socket.socket) -> None:
            nonlocal calls
            with conn:
                conn.settimeout(0.2)
                while not stop.is_set():
                    try:
                        data = conn.recv(4096)
                    except TimeoutError:
                        continue
                    except OSError:
                        break
                    if not data:
                        break
                    calls += 1
                    body = b'{"queues":[]}'
                    conn.sendall(f"HTTP/1.1 200 OK\r\nContent-Length: {len(body)}\r\n\r\n".encode() + body)

        def serve() -> None:
            while not stop.is_set():
                try:
                    conn, _ = lsock.accept()
                except TimeoutError:
                    continue
                except OSError:
                    break
                threading.Thread(target=handle_conn, args=(conn,), daemon=True).start()

        thread = threading.Thread(target=serve, daemon=True)
        thread.start()
        loop1 = asyncio.new_event_loop()
        client = AsyncClient(f"http://127.0.0.1:{port}", token="test", retries=1, timeout=1.0)
        try:
            loop1.run_until_complete(client.list_queues())
            self.assertEqual(calls, 1)
            with self.assertRaisesRegex(RuntimeError, "another event loop"):
                asyncio.run(client.enqueue("q", payload=1))
            self.assertEqual(calls, 1, "second event loop call must fail before sending")
        finally:
            loop1.run_until_complete(client.close())
            loop1.close()
            stop.set()
            thread.join(timeout=2)
            lsock.close()

    async def test_worker_refill_guards_stop_wait_lease_origin_and_distinct_release_errors(self) -> None:
        # Points E (Python mutations) + I (distinct LeaseLostError per run).
        # 1. Refill not requested while stopping; refill not requested after lost answer; oversized refill rejected.
        complete_bodies: list[dict[str, object]] = []
        errors: list[BaseException] = []
        done1 = asyncio.Event()
        drop_first_complete = True
        oversized_mode = False
        ran: list[int] = []

        async def route1(req: web.Request) -> web.StreamResponse:
            nonlocal drop_first_complete
            if req.path.startswith("/v1/events"):
                resp = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
                await resp.prepare(req)
                await resp.write(b": hi\n\n")
                await done1.wait()
                return resp
            if req.path == "/v1/next":
                return refused("not_found", 404)
            body = await req.json()
            if req.path == "/v1/claim":
                return web.json_response({"jobs": [claim(1)] if not ran else []})
            if req.path == "/v1/complete":
                complete_bodies.append(body)
                if drop_first_complete:
                    drop_first_complete = False
                    assert req.transport is not None
                    req.transport.close()
                    return web.Response()
                if oversized_mode:
                    # 2 refill jobs for 1 completed job must be rejected!
                    return web.json_response({"results": [{"ok": True}], "jobs": [claim(2), claim(3)]})
                return web.json_response({"results": [{"ok": True} for _ in body["jobs"]]})
            return web.json_response({"ok": True})

        app1 = web.Application()
        app1.router.add_route("*", "/{path:.*}", route1)
        srv1 = TestServer(app1)
        await srv1.start_server()
        try:
            # 1a. Lost answer to complete+refill must NOT send `claim` on the retry.
            async with AsyncClient(str(srv1.make_url("/")), token="test", retries=0) as client:
                worker = AsyncWorker(client, ["test"], concurrency=1, on_error=lambda e, _: errors.append(e))

                @worker.handler("test")
                async def h1(v: int, ctx: AsyncContext) -> int:
                    ran.append(v)
                    return v

                async with worker:
                    await asyncio.sleep(0.35)
                done1.set()
            self.assertGreaterEqual(len(complete_bodies), 2)
            self.assertIn("claim", complete_bodies[0])
            self.assertNotIn("claim", complete_bodies[1], "retry after lost answer must not ask for refill")

            # 1b. Oversized refill (2 jobs for 1 completion) must be rejected and not run.
            complete_bodies.clear()
            errors.clear()
            ran.clear()
            done1.clear()
            oversized_mode = True
            async with AsyncClient(str(srv1.make_url("/")), token="test", retries=0) as client:
                worker = AsyncWorker(client, ["test"], concurrency=1, on_error=lambda e, _: errors.append(e))

                @worker.handler("test")
                async def h2(v: int, ctx: AsyncContext) -> int:
                    ran.append(v)
                    return v

                async with worker:
                    await asyncio.sleep(0.25)
                done1.set()
            self.assertEqual(ran, [1], "oversized refill jobs must not run")
        finally:
            done1.set()
            await srv1.close()

        # 2. Refill while stopping must NOT include `claim`; stop(timeout=0) must wait for open `/v1/next`
        #    and release its late job; and lease deadline must count from `asked`, not answer.
        next_entered = asyncio.Event()
        next_release = asyncio.Event()
        released_ids: list[str] = []
        stopping_completes: list[dict[str, object]] = []
        handler_started = asyncio.Event()
        handler_finish = asyncio.Event()
        done2 = asyncio.Event()
        phase = "stopping-refill"
        ran2: list[int] = []
        lease_lost_elapsed: list[float] = []

        async def route2(req: web.Request) -> web.StreamResponse:
            if req.path.startswith("/v1/events"):
                resp = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
                await resp.prepare(req)
                await resp.write(b": hi\n\n")
                await done2.wait()
                return resp
            if req.path == "/v1/next":
                if phase == "open-wait":
                    next_entered.set()
                    await next_release.wait()
                    return web.json_response({"jobs": [claim(99)]})
                return refused("not_found", 404)
            if req.path == "/v1/claim":
                if phase == "stopping-refill" and not ran2:
                    return web.json_response({"jobs": [claim(10)]})
                if phase == "lease-origin" and not ran2:
                    await asyncio.sleep(0.55)
                    return web.json_response({"jobs": [claim(20)]})
                return web.json_response({"jobs": []})
            if req.path == "/v1/complete":
                body = await req.json()
                stopping_completes.append(body)
                return web.json_response({"results": [{"ok": True} for _ in body["jobs"]]})
            if req.path.endswith("/wait"):
                released_ids.append(req.path)
                return web.json_response({"state": "waiting"})
            if req.path.endswith("/heartbeat"):
                await done2.wait()
                return web.json_response({"cancelled": False})
            return web.json_response({"ok": True})

        app2 = web.Application()
        app2.router.add_route("*", "/{path:.*}", route2)
        srv2 = TestServer(app2)
        await srv2.start_server()
        try:
            # 2a. Stopping while handler finishes -> /v1/complete has no `claim`.
            async with AsyncClient(str(srv2.make_url("/")), token="test", retries=0) as client:
                worker = AsyncWorker(client, ["test"], concurrency=1)

                @worker.handler("test")
                async def hs(v: int, ctx: AsyncContext) -> int:
                    ran2.append(v)
                    handler_started.set()
                    await handler_finish.wait()
                    return v

                await worker.start()
                await asyncio.wait_for(handler_started.wait(), 2.0)
                stop_task = asyncio.create_task(worker.stop(timeout=2.0))
                await asyncio.sleep(0.05)
                handler_finish.set()
                await asyncio.wait_for(stop_task, 2.0)
            self.assertEqual(len(stopping_completes), 1)
            self.assertNotIn("claim", stopping_completes[0], "must not ask for refill while stopping")

            # 2b. stop(timeout=0) waits for an open `/v1/next` and releases late jobs without running them.
            phase = "open-wait"
            ran2.clear()
            released_ids.clear()
            async with AsyncClient(str(srv2.make_url("/")), token="test", retries=0) as client:
                worker = AsyncWorker(client, ["test"], concurrency=1)

                @worker.handler("test")
                async def hw(v: int, ctx: AsyncContext) -> int:
                    ran2.append(v)
                    return v

                await worker.start()
                await asyncio.wait_for(next_entered.wait(), 2.0)
                t0 = asyncio.get_running_loop().time()

                async def release_soon() -> None:
                    await asyncio.sleep(1.25)
                    next_release.set()

                rel = asyncio.create_task(release_soon())
                await asyncio.wait_for(worker.stop(timeout=0), 3.0)
                elapsed = asyncio.get_running_loop().time() - t0
                await rel
            self.assertGreaterEqual(elapsed, 1.2, "stop(timeout=0) did not wait for open /v1/next")
            self.assertEqual(ran2, [], "late job from /v1/next ran after stop")
            self.assertEqual(released_ids, ["/v1/jobs/99/wait"])

            # 2c. Lease deadline counts from `asked`, not from when the answer arrived.
            phase = "lease-origin"
            ran2.clear()
            lease_done = asyncio.Event()
            async with AsyncClient(str(srv2.make_url("/")), token="test", retries=0) as client:
                worker = AsyncWorker(client, ["test"], concurrency=1, lease_ms=1000)

                @worker.handler("test")
                async def hl(v: int, ctx: AsyncContext) -> int:
                    ran2.append(v)
                    t_start = asyncio.get_running_loop().time()
                    try:
                        await ctx.wait_cancelled()
                    finally:
                        lease_lost_elapsed.append(asyncio.get_running_loop().time() - t_start)
                        lease_done.set()
                    return v

                async with worker:
                    await asyncio.wait_for(lease_done.wait(), 3.0)
            self.assertLess(lease_lost_elapsed[0], 0.65, f"lease counted from answer instead of asked: {lease_lost_elapsed[0]:.3f} s")

            # 2d. Point I: distinct LeaseLostError instances per released run from AsyncWorker (no shared traceback).
            phase = "distinct-release"
            ended_errors: list[BaseException | None] = []
            released_done = asyncio.Event()
            claimed_count = 0

            async def route_release(req: web.Request) -> web.StreamResponse:
                nonlocal claimed_count
                if req.path.startswith("/v1/events"):
                    resp = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
                    await resp.prepare(req)
                    await resp.write(b": hi\n\n")
                    await released_done.wait()
                    return resp
                if req.path == "/v1/next":
                    return refused("not_found", 404)
                if req.path == "/v1/claim":
                    if claimed_count < 2:
                        claimed_count += 1
                        return web.json_response({"jobs": [claim(100 + claimed_count)]})
                    return web.json_response({"jobs": []})
                if req.path == "/v1/complete":
                    body = await req.json()
                    return web.json_response({"results": [{"ok": True} for _ in body["jobs"]]})
                return web.json_response({"ok": True})

            app_rel = web.Application()
            app_rel.router.add_route("*", "/{path:.*}", route_release)
            srv_rel = TestServer(app_rel)
            await srv_rel.start_server()
            try:
                runs_seen: list[object] = []
                async with AsyncClient(str(srv_rel.make_url("/")), token="test", retries=0) as client:
                    worker = AsyncWorker(client, ["test"], concurrency=1)

                    @worker.handler("test")
                    async def hr(v: int, ctx: AsyncContext) -> int:
                        runs_seen.append(ctx._run)
                        if len(runs_seen) == 2:
                            released_done.set()
                        return v

                    async with worker:
                        await asyncio.wait_for(released_done.wait(), 2.0)
                        await asyncio.sleep(0.05)
                ended_errors = [getattr(r, "ended", None) for r in runs_seen]
                self.assertEqual(len(ended_errors), 2)
                self.assertIsInstance(ended_errors[0], LeaseLostError)
                self.assertIsInstance(ended_errors[1], LeaseLostError)
                self.assertIsNot(ended_errors[0], ended_errors[1], "released runs must not share one LeaseLostError instance")
            finally:
                released_done.set()
                await srv_rel.close()
        finally:
            done2.set()
            await srv2.close()

    def test_threaded_enqueue_batching_promises_and_sync_worker_fast_path(self) -> None:
        # Verifies threaded Client.enqueue fast queue (batching, close(), fork, loop thread,
        # KeyboardInterrupt while waiting, tracing, forbidden isolation) and threaded Worker fast path.
        import signal
        import threading
        import warnings
        from concurrent.futures import ThreadPoolExecutor

        from systole_client import Context, Worker

        batch_requests = 0
        single_requests = 0
        hang_next = threading.Event()
        release_hang = threading.Event()
        in_hang = threading.Event()
        seen_traceparents: list[object] = []

        async def route(req: web.Request) -> web.StreamResponse:
            nonlocal batch_requests, single_requests
            if req.path == "/v1/jobs/batch":
                batch_requests += 1
                body = await req.json()
                if any(j["queue"] == "forbid" for j in body["jobs"]):
                    return refused("forbidden", 403)
                for j in body["jobs"]:
                    seen_traceparents.append(j.get("traceparent"))
                return web.json_response(
                    {"jobs": [{"id": f"j-{j['payload']}", "duplicate": False} for j in body["jobs"]]}, status=201
                )
            if req.path == "/v1/jobs":
                single_requests += 1
                body = await req.json()
                if hang_next.is_set():
                    in_hang.set()
                    await asyncio.to_thread(release_hang.wait, 5)
                if body["queue"] == "forbid":
                    return refused("forbidden", 403)
                seen_traceparents.append(body.get("traceparent"))
                return web.json_response({"id": f"j-{body['payload']}", "duplicate": False}, status=201)
            return web.json_response({"ok": True})

        # Run aiohttp TestServer on a background loop so blocking Client threads can talk to it.
        srv_loop = asyncio.new_event_loop()
        srv_ready = threading.Event()
        srv_stop = threading.Event()
        url_holder: list[str] = []

        def run_server() -> None:
            async def serve() -> None:
                app = web.Application()
                app.router.add_route("*", "/{path:.*}", route)
                srv = TestServer(app)
                await srv.start_server()
                url_holder.append(str(srv.make_url("/")))
                srv_ready.set()
                await asyncio.to_thread(srv_stop.wait)
                await srv.close()

            srv_loop.run_until_complete(serve())
            srv_loop.close()

        t_srv = threading.Thread(target=run_server, daemon=True)
        t_srv.start()
        self.assertTrue(srv_ready.wait(5))
        base_url = url_holder[0]
        try:
            # 1. 32 concurrent threads share /v1/jobs/batch, isolate forbidden, and return exact per-caller ids.
            with Client(base_url, token="test", retries=0) as client:
                barrier = threading.Barrier(32)

                def add_one(idx: int) -> Enqueued | str:
                    barrier.wait()
                    q = "forbid" if idx == 15 else "work"
                    try:
                        return client.enqueue(q, payload=idx)
                    except SystoleError as err:
                        return err.code

                with ThreadPoolExecutor(32) as pool:
                    out = list(pool.map(add_one, range(32)))
                for idx, res in enumerate(out):
                    if idx == 15:
                        self.assertEqual(res, "forbidden")
                    else:
                        self.assertEqual(res, Enqueued(f"j-{idx}", False))
                self.assertGreater(batch_requests, 0, "concurrent threaded enqueues must share batch requests")

                # 2. Calling Client.enqueue from its own event loop thread raises RuntimeError.
                loop_err: list[BaseException] = []
                loop_done = threading.Event()

                def on_loop() -> None:
                    try:
                        client.enqueue("work", payload="bad")
                    except BaseException as exc:
                        loop_err.append(exc)
                    finally:
                        loop_done.set()

                client._loop.call_soon_threadsafe(on_loop)
                self.assertTrue(loop_done.wait(2))
                self.assertEqual(len(loop_err), 1)
                self.assertIsInstance(loop_err[0], RuntimeError)
                self.assertIn("event loop", str(loop_err[0]))

                # 3. Calling Client.enqueue after fork raises RuntimeError mentioning fork.
                if hasattr(os, "fork"):
                    with warnings.catch_warnings():
                        warnings.simplefilter("ignore", DeprecationWarning)
                        pid = os.fork()
                    if pid == 0:
                        signal.alarm(3)
                        code = 1
                        try:
                            client.enqueue("work", payload="forked")
                        except RuntimeError as exc:
                            code = 0 if "fork" in str(exc) else 2
                        finally:
                            os._exit(code)
                    self.assertEqual(os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]), 0)

                # 4. KeyboardInterrupt while waiting interrupts promptly, and next enqueue on same thread works.
                if threading.current_thread() is threading.main_thread():
                    hang_next.set()
                    in_hang.clear()
                    release_hang.clear()

                    def send_sigint() -> None:
                        if in_hang.wait(2):
                            os.kill(os.getpid(), signal.SIGINT)

                    kicker = threading.Thread(target=send_sigint, daemon=True)
                    kicker.start()
                    with self.assertRaises(KeyboardInterrupt):
                        client.enqueue("work", payload="interrupted")
                    hang_next.clear()
                    release_hang.set()
                    kicker.join(2)
                    self.assertEqual(client.enqueue("work", payload="after-int"), Enqueued("j-after-int", False))

            # 5. Client.close() while another thread is blocked inside enqueue reports outcome_unknown.
            hang_next.set()
            in_hang.clear()
            release_hang.clear()
            c2 = Client(base_url, token="test", retries=0)
            close_err: list[BaseException] = []

            def blocked_enqueue() -> None:
                try:
                    c2.enqueue("work", payload="closing")
                except BaseException as exc:
                    close_err.append(exc)

            t_call = threading.Thread(target=blocked_enqueue, daemon=True)
            t_call.start()
            self.assertTrue(in_hang.wait(2))
            c2.close()
            release_hang.set()
            t_call.join(3)
            self.assertFalse(t_call.is_alive())
            self.assertEqual(len(close_err), 1)
            self.assertIsInstance(close_err[0], SystoleError)
            assert isinstance(close_err[0], SystoleError)
            self.assertTrue(close_err[0].outcome_unknown)
            hang_next.clear()

            # 6. Tracing on Client.enqueue injects traceparent and records added/failed spans.
            span_events: list[str] = []

            class FakeSpan:
                traceparents = ["00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"]

                def added(self, added: list[Enqueued]) -> None:
                    span_events.append(f"added:{added[0].id}")

                def failed(self, error: BaseException) -> None:
                    span_events.append(f"failed:{type(error).__name__}")

            class FakeTracing:
                def add(self, kind: str, bodies: list[dict[str, object]], server: tuple[str, int]) -> FakeSpan:
                    span_events.append(f"start:{kind}")
                    return FakeSpan()

                def attempt(self, job: object, worker: str, server: tuple[str, int]) -> None:
                    return None

            seen_traceparents.clear()
            with Client(base_url, token="test", retries=0, tracing=FakeTracing()) as traced:  # type: ignore[arg-type]
                res = traced.enqueue("work", payload="traced")
                self.assertEqual(res, Enqueued("j-traced", False))
                with self.assertRaises(SystoleError):
                    traced.enqueue("forbid", payload="bad")
            self.assertEqual(seen_traceparents[0], "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
            self.assertEqual(span_events, ["start:one", "added:j-traced", "start:one", "failed:SystoleError"])
        finally:
            release_hang.set()
            srv_stop.set()
            t_srv.join(timeout=3)

        # 7. Threaded Worker sync fast path: completes batch + refill, handles JobError and stop() from handler.
        srv2_loop = asyncio.new_event_loop()
        srv2_ready = threading.Event()
        srv2_stop = threading.Event()
        url2: list[str] = []
        failed_jobs: list[str] = []
        completed_ids: list[str] = []
        claimed_seq = 0

        async def route_worker(req: web.Request) -> web.StreamResponse:
            nonlocal claimed_seq
            if req.path.startswith("/v1/events"):
                resp = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
                await resp.prepare(req)
                await resp.write(b": hi\n\n")
                await asyncio.to_thread(srv2_stop.wait)
                return resp
            if req.path == "/v1/next":
                return refused("not_found", 404)
            body = await req.json()
            if req.path == "/v1/claim":
                if claimed_seq >= 4:
                    return web.json_response({"jobs": []})
                batch_jobs = []
                for _ in range(min(body["limit"], 4 - claimed_seq)):
                    claimed_seq += 1
                    batch_jobs.append(claim(claimed_seq))
                return web.json_response({"jobs": batch_jobs})
            if req.path == "/v1/complete":
                for j in body["jobs"]:
                    completed_ids.append(j["id"])
                return web.json_response({"results": [{"ok": True} for _ in body["jobs"]]})
            if req.path.endswith("/fail"):
                failed_jobs.append(req.path)
                return web.json_response({"state": "failed"})
            return web.json_response({"ok": True})

        def run_server2() -> None:
            async def serve2() -> None:
                app = web.Application()
                app.router.add_route("*", "/{path:.*}", route_worker)
                srv = TestServer(app)
                await srv.start_server()
                url2.append(str(srv.make_url("/")))
                srv2_ready.set()
                await asyncio.to_thread(srv2_stop.wait)
                await srv.close()

            srv2_loop.run_until_complete(serve2())
            srv2_loop.close()

        t_srv2 = threading.Thread(target=run_server2, daemon=True)
        t_srv2.start()
        self.assertTrue(srv2_ready.wait(5))
        try:
            ran: list[int] = []
            ran_lock = threading.Lock()
            all_seen = threading.Event()
            with Client(url2[0], token="test", retries=0) as c_w:
                worker = Worker(c_w, ["test"], concurrency=4, on_error=lambda *_: None)

                @worker.handler("test")
                def sync_handle(v: int, ctx: Context) -> int:
                    with ran_lock:
                        ran.append(v)
                        if len(ran) == 4:
                            all_seen.set()
                    if v == 2:
                        raise StopIteration("boom")
                    if v == 4:
                        worker.stop()
                    return v * 10

                worker.start()
                self.assertTrue(all_seen.wait(5))
                worker.stop(timeout=5)
            self.assertEqual(sorted(ran), [1, 2, 3, 4])
            self.assertEqual(sorted(completed_ids), ["1", "3", "4"])
            self.assertEqual(failed_jobs, ["/v1/jobs/2/fail"])
        finally:
            srv2_stop.set()
            t_srv2.join(timeout=3)
