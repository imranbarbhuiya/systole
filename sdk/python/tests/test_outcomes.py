import asyncio
import os
import re
import unittest
from collections import Counter
from uuid import uuid4

from aiohttp import ClientSession
from aiohttp.test_utils import TestServer

from systole_client import (
    AsyncClient,
    AsyncContext,
    AsyncWorker,
    AwaitedJob,
    Client,
    Context,
    Enqueued,
    JobError,
    JobInfo,
    LeaseLostError,
    NewJob,
    OutcomeUnknownError,
    SystoleError,
    Worker,
    WorkerOptions,
    WorkerStoppedError,
)
from systole_client.errors import asks_to_hold
from tests.relay import Fault, Relay
from tests.server import TOKEN, server
from tests.test_server import BINARY, until

OLDER = [path for path in os.getenv("SYSTOLE_OLD_BINS", "").split(",") if path]


@unittest.skipUnless(BINARY, "Set SYSTOLE_BIN to test the server")
class Outcomes(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        asyncio.get_running_loop().set_debug(False)
        self.q = "test-" + uuid4().hex
        self.url = self.enterContext(server(BINARY))
        self.direct = await self.enterAsyncContext(AsyncClient(self.url, token=TOKEN))
        self.relay = Relay(self.url, await self.enterAsyncContext(ClientSession()))
        proxy = await self.enterAsyncContext(TestServer(self.relay.app))
        self.relayed = str(proxy.make_url("/"))
        self.client = await self.enterAsyncContext(AsyncClient(self.relayed, token=TOKEN))
        self.errors: list[tuple[str | None, Exception]] = []

    def worker(self, **options: int) -> AsyncWorker:
        def report(error: Exception, job: JobInfo | None) -> None:
            self.errors.append((job.name if job else None, error))

        settings: WorkerOptions = {"lease_ms": options.get("lease_ms", 30000), "on_error": report}
        worker = AsyncWorker(self.client, [self.q], **settings)
        self.addAsyncCleanup(worker.stop, 0)
        return worker

    def claims_say_what_is_lost(self) -> None:
        """Stand in for a server that sends `on_lost` in a claim."""

        def answer(path: str, text: str) -> str:
            if path != "/v1/claim":
                return text
            return re.sub(
                r'"name":"(\w+)"',
                lambda m: f'{m[0]},"on_lost":"{"hold" if m[1] == "pay" else "retry"}"',
                re.sub(r',"on_lost":"\w+"', "", text),
            )

        self.relay.answer = answer

    async def eventually(self, what: str, ready: "asyncio.Event") -> None:
        try:
            await asyncio.wait_for(ready.wait(), 10)
        except TimeoutError:
            self.fail(what)

    async def test_options_and_awaited_jobs(self) -> None:
        c, q = self.client, self.q
        first = await c.enqueue(q, name="first")
        waits: NewJob = {
            "queue": q,
            "name": "second",
            "on_lost": "hold",
            "after": {"jobs": [first.id], "when": "finished"},
        }
        second = (await c.enqueue_many([waits]))[0]
        third = await c.enqueue(q, name="third", after={"jobs": [second.id]})
        job = await c.get_job(second.id)
        assert job
        self.assertEqual((job.state, job.on_lost), ("blocked", "hold"))
        self.assertEqual(job.after, [AwaitedJob(first.id, "ready", True)])
        self.assertEqual([j.id for j in await c.list_jobs(queue=q, state="blocked")], [third.id, second.id])
        self.assertEqual((await c.get_queue(q)).counts.blocked, 2)
        with self.assertRaises(SystoleError) as refused:
            await c.enqueue(q, after={"jobs": [first.id]}, delay_ms=1)
        self.assertEqual(refused.exception.code, "invalid")

        await c.enqueue(q, 1, unique_key="k", delay_ms=60000)
        added = await c.enqueue(q, 2, unique_key="k", delay_ms=60000, on_duplicate="replace")
        self.assertEqual((added.duplicate, added.replaced), (True, True))
        kept = await c.enqueue(q, 3, unique_key="k")
        self.assertEqual(kept, Enqueued(added.id, True, False))
        replaced = await c.get_job(added.id)
        assert replaced
        self.assertEqual((replaced.payload, replaced.on_lost, replaced.after), (2, "retry", None))
        await c.put_schedule(
            "s", {"queue": q, "on_lost": "hold", "on_duplicate": "keep", "unique_key": "s"}, every_ms=60000
        )
        self.assertEqual((await c.list_schedules())[0].job["on_lost"], "hold")

    async def test_calls_by_key(self) -> None:
        c, q = self.client, self.q
        self.assertIsNone(await c.get_job_by_key(q, "k & 1"))
        job = await c.enqueue(q, unique_key="k & 1", delay_ms=60000)
        found = await c.get_job_by_key(q, "k & 1")
        assert found
        self.assertEqual((found.id, found.state), (job.id, "scheduled"))
        self.assertEqual(await c.run_by_key(q, "k & 1"), "ready")
        self.assertEqual(await c.run_job(job.id), "ready")
        self.assertEqual(await c.cancel_by_key(q, "k & 1"), "cancelled")
        with self.assertRaises(SystoleError) as gone:
            await c.run_by_key(q, "k & 1")
        self.assertEqual(gone.exception.code, "not_found")
        with self.assertRaises(SystoleError) as refused:
            await c.settle(job.id)
        self.assertEqual((refused.exception.code, refused.exception.outcome_unknown), ("conflict", False))

    async def test_lost_answers_to_calls_that_may_hit_something_else(self) -> None:
        c, q = self.client, self.q
        job = await c.enqueue(q, unique_key="k", delay_ms=60000)
        self.relay.fault = lambda path, body: "unanswered"
        self.relay.sent.clear()
        for call in (
            c.run_job(job.id),
            c.run_by_key(q, "k"),
            c.cancel_by_key(q, "k"),
            c.settle(job.id),
        ):
            with self.assertRaises(SystoleError) as caught:
                await call
            self.assertTrue(caught.exception.outcome_unknown)
        self.assertEqual(len(self.relay.sent), 4)
        found = await self.direct.get_job(job.id)
        assert found
        self.assertEqual(found.state, "cancelled")

    async def test_a_job_after_a_batch(self) -> None:
        def run() -> None:
            with Client(self.url, token=TOKEN) as client:
                batch: list[NewJob] = [
                    {"queue": self.q, "name": "page", "payload": n, "max_attempts": 1} for n in range(2)
                ]
                added = client.enqueue_many_then(batch, {"queue": self.q, "name": "bind"}, when="finished")
                info = client.get_job(added.then.id)
                assert info
                self.assertEqual((len(added.jobs), info.state), (2, "blocked"))
                alone = client.enqueue_many_then([], {"queue": self.q, "name": "bind"})
                self.assertEqual(alone.jobs, [])
                worker = Worker(client, [self.q], on_error=lambda error, job: None)
                seen: dict[str, list[AwaitedJob] | None] = {}

                @worker.handler("page")
                def page(payload: int, ctx: Context) -> None:
                    seen["page"] = ctx.after
                    if payload:
                        raise JobError("torn", retry=False)

                @worker.handler("bind")
                def bind(payload: object, ctx: Context) -> None:
                    seen[ctx.id] = ctx.after

                with worker:
                    for item in (added.then, alone.then):
                        asyncio.run(self.finished(item.id))
                good, torn = added.jobs
                self.assertEqual(
                    seen,
                    {
                        "page": None,
                        alone.then.id: None,
                        added.then.id: [
                            AwaitedJob(good.id, "completed", False),
                            AwaitedJob(torn.id, "failed", False),
                        ],
                    },
                )

        await asyncio.to_thread(run)

    async def finished(self, job_id: str) -> None:
        async with AsyncClient(self.url, token=TOKEN) as client:
            await until(client, job_id)

    async def test_a_batch_with_a_last_job_repeats_only_with_every_key(self) -> None:
        c, q = self.client, self.q
        lose = 1

        def fault(path: str, body: str) -> Fault:
            nonlocal lose
            lose -= 1
            return "unanswered" if lose >= 0 else None

        self.relay.fault = fault
        with self.assertRaises(SystoleError) as caught:
            await c.enqueue_many_then([{"queue": q, "unique_key": "a"}], {"queue": q})
        self.assertTrue(caught.exception.outcome_unknown)
        lose = 1
        added = await c.enqueue_many_then([{"queue": q, "unique_key": "b"}], {"queue": q, "unique_key": "c"})
        self.assertTrue(added.jobs[0].duplicate and added.then.duplicate)
        self.assertEqual(self.relay.count("/v1/jobs/batch"), 3)
        self.assertEqual(len(await self.direct.list_jobs(queue=q)), 4)

    async def test_too_many_waiting_jobs_fail_only_their_own_call(self) -> None:
        c, q = self.client, self.q
        first = await c.enqueue(q)
        waiting: NewJob = {"queue": q, "after": {"jobs": [first.id]}}
        await c.enqueue_many([waiting] * 1000)
        good, bad, other = await asyncio.gather(
            c.enqueue(q, 1), c.enqueue(q, after={"jobs": [first.id]}), c.enqueue(q, 2), return_exceptions=True
        )
        self.assertIsInstance(good, Enqueued)
        self.assertIsInstance(other, Enqueued)
        assert isinstance(bad, SystoleError)
        self.assertEqual(bad.code, "conflict")

    async def test_not_knowing_holds_the_job(self) -> None:
        c, q = self.client, self.q
        worker = self.worker(lease_ms=1000)
        runs: Counter[str] = Counter()
        left: list[asyncio.Task[object]] = []

        @worker.handler("direct")
        async def direct(payload: object, ctx: AsyncContext) -> None:
            runs[ctx.name] += 1

            async def report() -> None:
                while True:
                    await ctx.progress(50)

            async def late() -> object:
                await asyncio.sleep(0.1)
                return 1

            # Whatever the handler leaves behind may not make the held job active again.
            left.append(asyncio.create_task(report()))
            left.append(asyncio.create_task(ctx.step("late", late)))
            await asyncio.sleep(0.05)
            raise OutcomeUnknownError("the bank did not answer")

        @worker.handler("wrapped")
        def wrapped(payload: object, ctx: Context) -> None:
            runs[ctx.name] += 1
            try:
                raise OutcomeUnknownError("the bank did not answer")
            except OutcomeUnknownError as error:
                raise RuntimeError("paying failed") from error

        @worker.handler("grouped")
        async def grouped(payload: object, ctx: AsyncContext) -> None:
            runs[ctx.name] += 1
            async with asyncio.TaskGroup() as group:
                group.create_task(self.unsure())

        @worker.handler("decided")
        async def decided(payload: object, ctx: AsyncContext) -> None:
            runs[ctx.name] += 1
            try:
                await self.unsure()
            except OutcomeUnknownError as error:
                raise JobError("the bank said no", retry=False) from error

        lost: Counter[str] = Counter()

        def fault(path: str, body: str) -> Fault:
            # The first hold of each job takes effect, but its answer is lost.
            if '"hold":true' in body and not lost[path]:
                lost[path] += 1
                return "unanswered"
            return None

        self.relay.fault = fault
        names = ["direct", "wrapped", "grouped", "decided"]
        batch: list[NewJob] = [
            {"queue": q, "name": n, "backoff": {"kind": "fixed", "base_ms": 1}} for n in names
        ]
        added = dict(zip(names, await c.enqueue_many(batch), strict=True))
        async with worker:
            for name in names[:3]:
                await until(self.direct, added[name].id, "held")
            await until(self.direct, added["decided"].id, "failed")
            await asyncio.sleep(1.5)
            for name in names[:3]:
                job = await self.direct.get_job(added[name].id)
                assert job
                self.assertEqual((name, job.state, len(job.attempts)), (name, "held", 1))
                self.assertIn("the bank did not answer", job.error or "")
        for task in left:
            task.cancel()
        await asyncio.gather(*left, return_exceptions=True)
        self.assertEqual((await self.direct.get_queue(q)).counts.held, 3)
        self.assertEqual((sum(lost.values()), runs), (3, Counter(names)))
        self.assertEqual(Counter(name for name, _ in self.errors), Counter(names), self.errors)
        self.assertEqual(await c.settle(added["direct"].id, {"paid": True}), "completed")
        settled = await c.get_job(added["direct"].id)
        assert settled
        self.assertEqual(settled.result, {"paid": True})
        self.assertEqual(await c.retry(added["wrapped"].id), "ready")

    async def unsure(self) -> None:
        raise OutcomeUnknownError("the bank did not answer")

    async def test_last_requests_after_our_own_clock_ended_the_lease(self) -> None:
        worker = self.worker(lease_ms=1000)
        reasons: list[BaseException | None] = []

        @worker.handler("unsure")
        async def unsure(payload: object, ctx: AsyncContext) -> None:
            await ctx.wait_cancelled()
            reasons.append(ctx.reason)
            raise OutcomeUnknownError("cut off") from ctx.reason

        @worker.handler("done")
        def done(payload: object, ctx: Context) -> str:
            ctx.wait_cancelled()
            return "paid"

        # The server renews the lease, but we never learn of it.
        self.relay.fault = lambda path, body: "unanswered" if path.endswith("/heartbeat") else None
        async with worker:
            held = await self.direct.enqueue(self.q, name="unsure")
            completed = await self.direct.enqueue(self.q, name="done")
            await until(self.direct, held.id, "held")
            job = await until(self.direct, completed.id)
        self.assertEqual((job.result, job.attempt, job.attempts), ("paid", 1, []))
        self.assertIsInstance(reasons[0], LeaseLostError)

    async def test_stop_holds_or_puts_back(self) -> None:
        self.claims_say_what_is_lost()
        worker = self.worker()
        started = asyncio.Semaphore(0)

        async def handle(payload: object, ctx: AsyncContext) -> None:
            started.release()
            await ctx.wait_cancelled()
            assert ctx.reason
            if payload == "asks":
                raise OutcomeUnknownError("cut off") from ctx.reason
            raise ctx.reason

        worker.handler("pay")(handle)
        worker.handler("plain")(handle)
        async with worker:
            asks = await self.direct.enqueue(self.q, "asks", name="plain")
            pay = await self.direct.enqueue(self.q, name="pay", on_lost="hold")
            plain = await self.direct.enqueue(self.q, name="plain")
            for _ in range(3):
                await asyncio.wait_for(started.acquire(), 10)
            await worker.stop(timeout=0.01)
        await until(self.direct, asks.id, "held")
        cut = await until(self.direct, pay.id, "held")
        self.assertIn("Worker stopping", cut.error or "")
        self.assertEqual((await until(self.direct, plain.id, "ready")).attempt, 0)
        self.assertNotIn(WorkerStoppedError, [type(error) for name, error in self.errors if name == "plain"])

    async def test_a_network_break_ends_only_an_ordinary_job(self) -> None:
        self.claims_say_what_is_lost()
        worker = self.worker(lease_ms=1000)
        started = asyncio.Semaphore(0)
        finish, stopped = asyncio.Event(), asyncio.Event()
        steps: list[str] = []
        undisturbed: list[bool] = []

        async def step(ctx: AsyncContext) -> str:
            await ctx.step("charge", lambda: steps.append(ctx.name))
            undisturbed.append(not ctx.cancelled)
            return "paid"

        @worker.handler("pay")
        async def pay(payload: object, ctx: AsyncContext) -> str:
            started.release()
            await finish.wait()
            return await step(ctx)

        @worker.handler("plain")
        async def plain(payload: object, ctx: AsyncContext) -> str:
            started.release()
            await ctx.wait_cancelled()
            self.assertIsInstance(ctx.reason, LeaseLostError)
            stopped.set()
            return await step(ctx)

        async with worker:
            kept = await self.direct.enqueue(self.q, name="pay", on_lost="hold")
            lost = await self.direct.enqueue(self.q, name="plain", max_attempts=1)
            for _ in range(2):
                await asyncio.wait_for(started.acquire(), 10)
            self.relay.fault = lambda path, body: "lost"
            await until(self.direct, kept.id, "held")
            await until(self.direct, lost.id, "failed")
            await self.eventually("the ordinary one stops", stopped)
            finish.set()
            await asyncio.sleep(0.4)
            self.assertEqual(steps, [], "a step started on a lease that nobody confirmed")
            self.relay.fault = lambda path, body: None
            job = await until(self.direct, kept.id)
        self.assertEqual((job.result, job.attempt, job.attempts), ("paid", 1, []))
        self.assertEqual((steps, undisturbed), (["pay"], [True]))
        self.assertEqual([name for name, error in self.errors if name == "pay"], [])

    async def cut_off(self) -> str:
        """Start a job that is held when its worker is lost, and cut the network until it is held."""
        job = await self.direct.enqueue(self.q, name="pay", on_lost="hold")
        self.relay.fault = lambda path, body: "lost" if "/jobs/" in path or path == "/v1/complete" else None
        await until(self.direct, job.id, "held")
        return job.id

    async def test_a_finished_result_is_sent_until_the_network_is_back(self) -> None:
        self.claims_say_what_is_lost()
        worker = self.worker(lease_ms=1000)
        finish = asyncio.Event()

        @worker.handler("pay")
        def pay(payload: object, ctx: Context) -> str:
            asyncio.run_coroutine_threadsafe(finish.wait(), loop).result(20)
            return "paid"

        loop = asyncio.get_running_loop()
        async with worker:
            job_id = await self.cut_off()
            finish.set()
            async with asyncio.timeout(10):
                while self.relay.count(f"/v1/jobs/{job_id}/complete") < 2:
                    await asyncio.sleep(0.02)
            self.relay.fault = lambda path, body: None
            job = await until(self.direct, job_id)
        self.assertEqual((job.result, job.attempts), ("paid", []))

    async def test_a_settled_job_ends_its_handler(self) -> None:
        self.claims_say_what_is_lost()
        worker = self.worker(lease_ms=1000)
        reasons: list[BaseException | None] = []
        stopped = asyncio.Event()

        @worker.handler("pay")
        async def pay(payload: object, ctx: AsyncContext) -> str:
            await ctx.wait_cancelled()
            reasons.append(ctx.reason)
            stopped.set()
            return "too late"

        async with worker:
            job_id = await self.cut_off()
            await asyncio.sleep(0.3)
            self.assertEqual(reasons, [])
            await self.direct.settle(job_id, "by hand")
            self.relay.fault = lambda path, body: None
            await self.eventually("the worker lets go", stopped)
        self.assertIsInstance(reasons[0], LeaseLostError)
        self.assertEqual((await until(self.direct, job_id)).result, "by hand")

    async def test_a_claim_that_does_not_say_gets_no_more_time(self) -> None:
        def answer(path: str, text: str) -> str:
            return re.sub(r',"on_lost":"\w+"', "", text) if path == "/v1/claim" else text

        self.relay.answer = answer
        worker = self.worker(lease_ms=1000)
        stopped = asyncio.Event()

        @worker.handler("pay")
        async def pay(payload: object, ctx: AsyncContext) -> None:
            await ctx.wait_cancelled()
            stopped.set()
            ctx.check_cancelled()

        async with worker:
            await self.cut_off()
            await self.eventually("the handler stops", stopped)
        self.assertIsInstance(self.errors[-1][1], LeaseLostError)

    async def test_states_of_a_newer_server(self) -> None:
        c, q = self.client, self.q
        first = await c.enqueue(q)
        second = await c.enqueue(q, after={"jobs": [first.id]})
        self.relay.answer = lambda path, text: text.replace('"ready"', '"paused"').replace('"retry"', '"ask"')
        jobs = await c.list_jobs(queue=q)
        self.assertEqual(
            [(j.state, j.on_lost) for j in jobs], [("blocked", "unknown"), ("unknown", "unknown")]
        )
        job = await c.get_job(second.id)
        assert job
        self.assertEqual(job.after, [AwaitedJob(first.id, "unknown", True)])
        self.assertEqual(await c.run_job(first.id), "unknown")


class Older(unittest.IsolatedAsyncioTestCase):
    @unittest.skipUnless(OLDER, "Set SYSTOLE_OLD_BINS to test older servers")
    async def test_older_servers(self) -> None:
        asyncio.get_running_loop().set_debug(False)
        for path in OLDER:
            with self.subTest(path), server(path) as url:
                async with AsyncClient(url, token=TOKEN) as c:
                    await self.check(c)

    async def check(self, c: AsyncClient) -> None:
        good, unsure = await c.enqueue_many(
            [
                {"queue": "q", "name": "good"},
                {"queue": "q", "name": "unsure", "backoff": {"kind": "fixed", "base_ms": 1}},
            ]
        )
        self.assertFalse(good.replaced)
        worker = AsyncWorker(c, ["q"], on_error=lambda error, job: None)
        runs: list[object] = []

        @worker.handler("good")
        async def done(payload: object, ctx: AsyncContext) -> None:
            self.assertIsNone(ctx.after)

        @worker.handler("unsure")
        async def unknown(payload: object, ctx: AsyncContext) -> None:
            runs.append(ctx.attempt)
            raise OutcomeUnknownError("no answer")

        async with worker:
            await until(c, good.id)
            # It can't hold the job, but the job doesn't run again by itself either.
            job = await until(c, unsure.id, "failed")
        self.assertRegex(job.error or "", "(?s)no answer.*can't hold jobs")
        self.assertEqual((runs, job.on_lost, job.after), ([1], None, None))
        self.assertEqual(len(await c.list_jobs(queue="q")), 2)
        counts = (await c.get_queue("q")).counts
        self.assertEqual((counts.completed, counts.held, counts.blocked), (1, 0, 0))
        for call in (
            c.enqueue("q", on_lost="hold"),
            c.enqueue("q", unique_key="k", on_duplicate="replace"),
            c.enqueue("q", after={"jobs": [good.id]}),
            c.enqueue_many_then([{"queue": "q"}], {"queue": "q"}),
            c.get_job_by_key("q", "k"),
        ):
            with self.assertRaises(SystoleError) as refused:
                await call
            self.assertEqual(refused.exception.code, "invalid")


class Asking(unittest.TestCase):
    def caught(self, how: str) -> BaseException:
        try:
            try:
                raise OutcomeUnknownError("no answer")
            except OutcomeUnknownError as error:
                if how == "cause":
                    raise ValueError from error
                if how == "context":
                    raise ValueError  # noqa: B904 - the point of this case
                if how == "suppressed":
                    raise ValueError from None
                if how == "decision":
                    raise JobError("no") from error
                raise ExceptionGroup("all", [ValueError(), error]) from None
        except Exception as error:  # noqa: BLE001
            return error

    def test_what_asks_to_hold(self) -> None:
        for how in ("cause", "context", "group"):
            self.assertTrue(asks_to_hold(self.caught(how)), how)
        for how in ("suppressed", "decision"):
            self.assertFalse(asks_to_hold(self.caught(how)), how)
        loop = ValueError()
        loop.__cause__ = RuntimeError()
        loop.__cause__.__cause__ = loop
        self.assertFalse(asks_to_hold(loop))
        self.assertFalse(asks_to_hold(SystoleError("network", "no answer")))
