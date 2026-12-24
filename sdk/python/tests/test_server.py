import asyncio
import os
import signal
import sys
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from aiohttp import ClientSession, web
from aiohttp.test_utils import TestServer

from systole_client import (
    JSON,
    AsyncClient,
    AsyncContext,
    AsyncWorker,
    Client,
    Context,
    Enqueued,
    Job,
    JobCancelledError,
    JobError,
    NewJob,
    SystoleError,
    Worker,
    WorkerStoppedError,
    verify_webhook,
)
from tests.server import TOKEN, server

BINARY = os.getenv("SYSTOLE_BIN", "")


async def until(client: AsyncClient, job_id: str, state: str = "completed") -> Job:
    end = time.monotonic() + 15
    while time.monotonic() < end:
        job = await client.get_job(job_id)
        assert job is not None
        if job.state == state:
            return job
        if job.state == "failed":
            raise AssertionError(job.error)
        await asyncio.sleep(0.025)
    raise AssertionError(f"Timed out waiting for {state}: {job}")


@unittest.skipUnless(BINARY, "Set SYSTOLE_BIN to test the server")
class Server(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        asyncio.get_running_loop().set_debug(False)
        self.q = "test-" + uuid4().hex
        self.url = self.enterContext(server(BINARY))
        self.client = await self.enterAsyncContext(AsyncClient(self.url, token=TOKEN))
        self.errors: list[Exception] = []

    async def test_client(self) -> None:
        c, q = self.client, self.q
        async with AsyncClient(self.url, token="wrong") as bad:
            with self.assertRaises(SystoleError) as caught:
                await bad.list_queues()
            self.assertEqual(caught.exception.code, "unauthorized")

        await c.update_queue(
            q, max_active=4, max_active_per_group=2, paused=True, rate_limit={"limit": 3, "per_ms": 50}
        )
        self.assertEqual((await c.get_queue(q)).rate_limit, {"limit": 3, "per_ms": 50})
        await c.update_queue(q, rate_limit=None, paused=False)
        queue = (await c.list_queues())[0]
        self.assertEqual((queue.max_active, queue.max_active_per_group, queue.rate_limit), (4, 2, None))
        at = datetime.now(timezone.utc) + timedelta(days=1)
        group = "my customer / 42"
        job = await c.enqueue(
            q,
            [1, None, "☺"],
            name="mail",
            group=group,
            unique_key="unique",
            run_at=at,
            priority=23,
            max_attempts=3,
            backoff={"kind": "fixed", "base_ms": 1},
        )
        self.assertEqual(await c.enqueue(q, unique_key="unique"), Enqueued(job.id, True))
        detail = await c.get_job(job.id)
        assert detail
        self.assertEqual(
            (detail.state, detail.run_at, detail.priority, detail.group),
            ("scheduled", int(at.timestamp() * 1000), 23, group),
        )
        self.assertEqual(
            (detail.payload, detail.backoff.kind, detail.max_attempts), ([1, None, "☺"], "fixed", 3)
        )
        with self.assertRaises(SystoleError):
            await c.enqueue_many([{"queue": q}, {"queue": q, "delay_ms": 1, "run_at": 2}])
        self.assertEqual(len(await c.list_jobs(queue=q)), 1)
        ids = await c.enqueue_many([{"queue": q, "group": group}, {"queue": q}])
        self.assertEqual([j.id for j in await c.list_jobs(queue=q, group=group)], [ids[0].id, job.id])
        self.assertEqual([j.id for j in await c.list_jobs(before=ids[1].id, limit=1)], [ids[0].id])
        self.assertIsNone(await c.get_job("999999999"))
        self.assertEqual(await c.cancel(job.id), "cancelled")
        self.assertEqual(await c.retry(job.id), "ready")
        with self.assertRaises(SystoleError) as refused:
            await c.retry(job.id)
        self.assertEqual((refused.exception.code, refused.exception.outcome_unknown), ("conflict", False))
        await c.put_schedule(
            "morning",
            {"queue": q, "group": group, "name": "mail"},
            cron="0 9 * * 1-5",
            timezone="Asia/Kolkata",
        )
        schedule = (await c.list_schedules())[0]
        self.assertEqual((schedule.timezone, schedule.job["group"]), ("Asia/Kolkata", group))
        await c.run_schedule("morning")
        self.assertEqual((await c.list_jobs(queue=q))[0].schedule, "morning")
        await c.delete_schedule("morning")
        self.assertEqual(await c.list_schedules(), [])

    async def test_dropped_real_replies(self) -> None:
        requests = 0
        upstream = await self.enterAsyncContext(ClientSession())

        async def forward(req: web.Request) -> web.Response:
            nonlocal requests
            requests += 1
            async with upstream.post(
                self.url + req.path,
                data=await req.read(),
                headers={"Authorization": req.headers["Authorization"], "Content-Type": "application/json"},
            ) as answer:
                body = await answer.read()
                if requests <= 2:
                    assert req.transport
                    req.transport.close()
                return web.Response(status=answer.status, body=body)

        app = web.Application()
        app.router.add_post("/v1/jobs", forward)
        proxy = await self.enterAsyncContext(TestServer(app))
        async with AsyncClient(str(proxy.make_url("/")), token=TOKEN) as c:
            with self.assertRaises(SystoleError) as caught:
                await c.enqueue(self.q, "once")
            self.assertTrue(caught.exception.outcome_unknown)
            self.assertEqual(requests, 1)
            result = await c.enqueue(self.q, "twice", unique_key="key", unique_for_ms=60000)
            self.assertTrue(result.duplicate)
            self.assertEqual(requests, 3)
        self.assertEqual(len(await self.client.list_jobs(queue=self.q)), 2)

    async def test_signed_delivery(self) -> None:
        secret = "whsec_YWJj"

        async def receive(req: web.Request) -> web.Response:
            job = verify_webhook(secret, req.headers, await req.read())
            return web.json_response([job.id, job.queue, job.name, job.attempt, job.payload, job.traceparent])

        app = web.Application()
        app.router.add_post("/deliver", receive)
        receiver = await self.enterAsyncContext(TestServer(app))
        url = str(receiver.make_url("/deliver"))
        await self.client.update_queue(self.q, push={"url": url, "secret": secret})
        self.assertEqual((await self.client.get_queue(self.q)).push, {"url": url})
        trace = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
        job = await self.client.enqueue(self.q, "é", name="delivery", max_attempts=1, traceparent=trace)
        expected = [job.id, self.q, "delivery", 1, "é", trace]
        self.assertEqual((await until(self.client, job.id)).result, expected)

    async def test_signal_during_handler_and_checked_signal(self) -> None:
        c, q = self.client, self.q
        job = await c.enqueue(q, max_attempts=1)
        seen = 0
        worker = AsyncWorker(c, [q])

        @worker.handler()
        async def handle(payload: object, ctx: AsyncContext) -> str | None:
            nonlocal seen
            seen += 1
            if seen == 1:
                await c.signal(ctx.id, "go", 123)
            result = await ctx.wait_for_signal("go", 60000, validator=str)
            return result.payload

        async with worker:
            result = await until(c, job.id)
        self.assertEqual((result.result, result.attempt, seen), ("123", 1, 2))

    async def test_shared_rejection(self) -> None:
        c, q = self.client, self.q
        answers = await asyncio.gather(
            c.enqueue(q, 1), c.enqueue(q, 2, priority=101), c.enqueue(q, 3), return_exceptions=True
        )
        self.assertIsInstance(answers[1], SystoleError)
        self.assertEqual(
            [j.id for j in await c.list_jobs(queue=q)],
            [a.id for a in reversed(answers) if isinstance(a, Enqueued)],
        )

    async def test_limits(self) -> None:
        c, q = self.client, self.q
        await c.update_queue(q, max_active_per_group=1)
        jobs: list[NewJob] = [{"queue": q, "group": g} for g in ["a", "a", "b", "c"]]
        ids = await c.enqueue_many(jobs)
        running: set[str | None] = set()
        both = asyncio.Event()
        release = asyncio.Event()
        worker = AsyncWorker(c, [q], concurrency=2)

        @worker.handler()
        async def handle(payload: object, ctx: AsyncContext) -> str | None:
            self.assertNotIn(ctx.group, running)
            running.add(ctx.group)
            if len(running) == 2:
                both.set()
            await release.wait()
            running.remove(ctx.group)
            return ctx.group

        async with worker:
            try:
                await asyncio.wait_for(both.wait(), 5)
                self.assertEqual(running, {"a", "b"})
                self.assertEqual((await c.get_queue(q)).counts.active, 2)
            finally:
                release.set()
            for item in ids:
                finished = await until(c, item.id)
                self.assertEqual(finished.result, finished.group)
                self.assertEqual(finished.attempt, 1)

    async def test_sync_handler_outlives_lease(self) -> None:
        def run() -> None:
            with Client(self.url, token=TOKEN) as client:
                job = client.enqueue(self.q, "raw", name="slow", max_attempts=1)
                worker = Worker(client, [self.q], lease_ms=3500)

                @worker.handler("slow")
                def slow(payload: str, ctx: Context) -> JSON:
                    ctx.progress(42)
                    time.sleep(5.5)
                    return ctx.step("done", lambda: [payload, ctx.attempt])

                with worker:
                    deadline = time.monotonic() + 25
                    while time.monotonic() < deadline:
                        info = client.get_job(job.id)
                        assert info
                        if info.state in ("completed", "failed"):
                            self.assertEqual(
                                (info.result, info.progress, info.attempts), (["raw", 1], 42, [])
                            )
                            return
                        time.sleep(0.05)
                    self.fail("Worker did not complete")

        await asyncio.to_thread(run)

    async def test_blocking_workflow(self) -> None:
        c = self.client
        item = await c.enqueue(self.q, max_attempts=1)
        worker = AsyncWorker(c, [self.q])
        effects: list[int] = []

        @worker.handler()
        def handle(payload: object, ctx: Context) -> str | None:
            ctx.step("saved", lambda: effects.append(ctx.attempt))
            ctx.sleep("pause", 100)
            return ctx.wait_for_signal("go", 60000, validator=str).payload

        async with worker:
            async with asyncio.timeout(12):
                while True:
                    job = await until(c, item.id, "waiting")
                    if "$wait:go" in [step.key for step in job.steps]:
                        break
                    await asyncio.sleep(0.025)
            await c.signal(item.id, "go", 123)
            result = await until(c, item.id)
        self.assertEqual((result.result, result.attempt, effects), ("123", 1, [1]))

    async def test_cancel_running_job(self) -> None:
        c, q = self.client, self.q
        worker = AsyncWorker(c, [q], lease_ms=3000)
        started = asyncio.Event()
        stopped = asyncio.Event()
        reasons: list[BaseException | None] = []

        @worker.handler()
        async def handle(payload: object, ctx: AsyncContext) -> str:
            started.set()
            await ctx.wait_cancelled()
            reasons.append(ctx.reason)
            stopped.set()
            return "stale"

        async with worker:
            job = await c.enqueue(q)
            await asyncio.wait_for(started.wait(), 5)
            await c.cancel(job.id)
            await asyncio.wait_for(stopped.wait(), 4)
        self.assertIsInstance(reasons[0], JobCancelledError)
        self.assertIsNone((await until(c, job.id, "cancelled")).result)

    async def test_stop_and_put_back(self) -> None:
        c, q = self.client, self.q
        started = asyncio.Event()
        reasons: list[BaseException | None] = []
        worker = AsyncWorker(c, [q], concurrency=1)

        @worker.handler()
        async def handle(payload: object, ctx: AsyncContext) -> None:
            started.set()
            await ctx.wait_cancelled()
            reasons.append(ctx.reason)
            ctx.check_cancelled()

        async with worker:
            job = await c.enqueue(q, max_attempts=1)
            await asyncio.wait_for(started.wait(), 5)
            next_job = await c.enqueue(q)
            await worker.stop(timeout=0.01)
        self.assertIsInstance(reasons[0], WorkerStoppedError)
        for item in [job, next_job]:
            self.assertEqual((await until(c, item.id, "ready")).attempt, 0)
        with self.assertRaises(RuntimeError):
            await worker.start()

    async def test_invalid_payload_result_and_retry_policy(self) -> None:
        def validate(value: JSON) -> int:
            if type(value) is not int:
                raise ValueError("expected int")
            return value + 1

        c, q = self.client, self.q
        async with AsyncClient(self.url, token=TOKEN, validators={"number": validate}) as typed:
            with self.assertRaises(JobError):
                await typed.enqueue(q, "wrong", name="number")
            good = await typed.enqueue(q, 1, name="number")
            bad = await c.enqueue(q, "wrong", name="number")
            invalid = await c.enqueue(q, name="bad")
            worker = AsyncWorker(typed, [q], on_error=lambda error, job: self.errors.append(error))

            @worker.handler("number")
            async def number(payload: int, ctx: AsyncContext) -> int:
                if ctx.attempt == 1:
                    raise JobError("later", retry_in_ms=1)
                return payload

            @worker.handler("bad")
            def broken(payload: object, ctx: Context) -> object:
                return object()

            async with worker:
                done = await until(c, good.id)
                self.assertEqual((done.payload, done.result, done.attempt), (1, 2, 2))
                for item in (bad, invalid):
                    self.assertEqual((await until(c, item.id, "failed")).attempt, 1)
            self.assertEqual(len(self.errors), 3)

    async def test_timeout_wins_over_a_later_signal(self) -> None:
        c, q = self.client, self.q
        item = await c.enqueue(q)
        worker = AsyncWorker(c, [q], on_error=lambda error, job: self.errors.append(error))

        @worker.handler()
        async def handle(payload: object, ctx: AsyncContext) -> bool:
            reply = await ctx.wait_for_signal("approve", 100)
            if ctx.attempt == 1:
                await c.signal(item.id, "approve", True)
                raise JobError("retry now", retry_in_ms=1)
            return reply.timed_out

        async with worker:
            job = await until(c, item.id)
        self.assertEqual((job.attempt, job.result, len(job.signals)), (2, True, 1))
        self.assertIn("$timeout:approve", [s.key for s in job.steps])

    async def test_process_signals_and_worker_death(self) -> None:
        c = self.client
        for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGKILL):
            q = f"signal-{sig}"
            job = await c.enqueue(q, backoff={"kind": "fixed", "base_ms": 1})
            proc = await asyncio.create_subprocess_exec(
                sys.executable,
                "-u",
                "-c",
                CHILD,
                self.url,
                TOKEN,
                q,
                stdout=asyncio.subprocess.PIPE,
                stdin=asyncio.subprocess.PIPE,
            )
            assert proc.stdout and proc.stdin
            try:
                self.assertEqual(await asyncio.wait_for(proc.stdout.readline(), 20), b"started\n")
                proc.send_signal(sig)
                if sig != signal.SIGKILL:
                    await asyncio.sleep(0.1)
                    proc.stdin.write(b"finish\n")
                code = await asyncio.wait_for(proc.wait(), 15)
            finally:
                proc.stdin.close()
                if proc.returncode is None:
                    proc.kill()
                    await proc.wait()
            if sig == signal.SIGKILL:
                self.assertEqual(code, -signal.SIGKILL)
                worker = AsyncWorker(c, [q])

                repeats = 0

                async def effect() -> str:
                    nonlocal repeats
                    repeats += 1
                    return "ran twice"

                @worker.handler()
                async def resume(payload: object, ctx: AsyncContext) -> JSON:
                    return await ctx.step("saved", effect)

                async with worker:
                    result = await until(c, job.id)
                self.assertEqual(repeats, 0)
                self.assertEqual(
                    (result.result, result.attempt, result.attempts[0].error), ("once", 2, "lease expired")
                )
            else:
                self.assertEqual(code, 0)
                self.assertEqual((await until(c, job.id)).result, "done")


@unittest.skipUnless(BINARY, "Set SYSTOLE_BIN to test the server")
class Restarts(unittest.IsolatedAsyncioTestCase):
    async def test_sleep_and_signal_across_restarts(self) -> None:
        q = "restart"
        calls = 0

        async def handle(payload: object, ctx: AsyncContext) -> object:
            async def effect() -> None:
                nonlocal calls
                calls += 1

            await ctx.step("effect", effect)
            await ctx.sleep("pause", 1500)
            early = await ctx.wait_for_signal("early", 50000)
            late = await ctx.wait_for_signal("late", 50000)
            return [early.payload, late.payload]

        with tempfile.TemporaryDirectory() as data:
            for phase in range(3):
                with server(BINARY, data) as url:
                    async with AsyncClient(url, token=TOKEN) as c:
                        worker = AsyncWorker(c, [q])
                        worker.handler()(handle)
                        if phase == 0:
                            item = await c.enqueue(q, max_attempts=1)
                            await c.signal(item.id, "early", 1)
                            await c.signal(item.id, "early", 2)
                        elif phase == 2:
                            await c.signal(item.id, "late", None)
                        async with worker:
                            if phase == 0:
                                job = await until(c, item.id, "waiting")
                                self.assertIn("$sleep:pause", [s.key for s in job.steps])
                            elif phase == 1:
                                async with asyncio.timeout(12):
                                    while True:
                                        job = await until(c, item.id, "waiting")
                                        if "$wait:late" in [s.key for s in job.steps]:
                                            break
                                        await asyncio.sleep(0.05)
                            else:
                                job = await until(c, item.id)
                                self.assertEqual((job.result, job.attempt, calls), ([1, None], 1, 1))


CHILD = """
import sys
from systole_client import Client, Worker

with Client(sys.argv[1], token=sys.argv[2]) as c:
    worker = Worker(c, [sys.argv[3]], lease_ms=2000)
    @worker.handler()
    def job(payload, ctx):
        ctx.step("saved", lambda: "once")
        print("started")
        input()
        return "done"
    worker.run()
"""
