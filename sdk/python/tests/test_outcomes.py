import asyncio
import os
import json
import re
import time
import unittest
from collections import Counter
from typing import cast
from uuid import uuid4

from aiohttp import ClientSession
from aiohttp.test_utils import TestServer

from systole_client import (
    JSON,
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
from systole_client.models import BackoffOptions
from tests.relay import Fault, Late, Relay, Reply
from tests.server import TOKEN, server
from tests.test_server import BINARY, until

TRACE = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
REFUSED = Reply(409, json.dumps({"error": {"code": "lease_lost", "message": "over"}}))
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
        queue = await c.get_queue(q)
        self.assertEqual(queue.counts.blocked, 2)
        self.assertIsInstance(queue.oldest_ready_at, int)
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
        for dots in (".", ".."):
            job = await c.enqueue(q, unique_key=dots, delay_ms=60000)
            found = await c.get_job_by_key(q, dots)
            self.assertEqual(found and found.id, job.id)
            self.assertEqual(await c.cancel_by_key(q, dots), "cancelled")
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

    async def done(self, worker: AsyncWorker) -> None:
        async with asyncio.timeout(10):
            while worker.running:
                await asyncio.sleep(0.02)

    async def test_a_refused_repeat_of_a_hold_means_that_the_first_one_worked(self) -> None:
        worker = self.worker()
        holds = 0

        def fault(path: str, body: str) -> Fault:
            nonlocal holds
            if not path.endswith("/fail"):
                return None
            holds += 1
            return "unanswered" if holds == 1 else None

        answers: list[str] = []

        def answer(path: str, text: str) -> str:
            if path.endswith("/fail"):
                answers.append(text)
            return text

        self.relay.fault, self.relay.answer = fault, answer
        worker.handler("unsure")(self.no_answer)
        async with worker:
            job = await self.direct.enqueue(self.q, name="unsure")
            await until(self.direct, job.id, "held")
            await self.done(worker)
            await until(self.direct, job.id, "held")
        self.assertIn("lease_lost", answers[-1])
        self.assertEqual((holds, [type(error) for _, error in self.errors]), (2, [OutcomeUnknownError]))

    async def no_answer(self, payload: object, ctx: AsyncContext) -> None:
        raise OutcomeUnknownError("no answer")

    async def test_a_hold_waits_for_everything_that_uses_the_lease(self) -> None:
        worker = self.worker(lease_ms=1000)
        beating, saving = asyncio.Event(), asyncio.Event()
        out: Counter[str] = Counter()
        at_hold: dict[str, int] = {}
        left: list[asyncio.Task[object]] = []

        def fault(path: str, body: str) -> Fault:
            job = path.split("/")[-2] if "/steps/" not in path else path.split("/")[-3]
            if path.endswith("/fail"):
                at_hold[job] = out[job]
            if not path.endswith("/heartbeat") and "/steps/" not in path:
                return None
            out[job] += 1
            (saving if "/steps/" in path else beating).set()
            return Late(asyncio.sleep(0.15))

        def answer(path: str, text: str) -> str:
            if path.endswith("/heartbeat") or "/steps/" in path:
                out[path.split("/")[3]] -= 1
            return text

        self.relay.fault, self.relay.answer = fault, answer

        @worker.handler("beats")
        async def beats(payload: object, ctx: AsyncContext) -> None:
            await beating.wait()
            raise OutcomeUnknownError("no answer")

        @worker.handler("saves")
        async def saves(payload: object, ctx: AsyncContext) -> None:
            left.append(asyncio.create_task(ctx.step("left behind", lambda: "done")))
            await saving.wait()
            raise OutcomeUnknownError("no answer")

        async with worker:
            jobs = [await self.direct.enqueue(self.q, name=name) for name in ("beats", "saves")]
            for job in jobs:
                await until(self.direct, job.id, "held")
            await self.done(worker)
        await asyncio.gather(*left, return_exceptions=True)
        self.assertEqual(at_hold, {job.id: 0 for job in jobs})
        saved = await self.direct.get_job(jobs[1].id)
        assert saved
        self.assertEqual([step.result for step in saved.steps], ["done"])

    async def test_a_handler_is_heard_even_if_its_job_is_gone(self) -> None:
        worker = self.worker(lease_ms=1000)
        started = asyncio.Semaphore(0)

        async def handle(payload: object, ctx: AsyncContext) -> None:
            started.release()
            await ctx.wait_cancelled()
            if ctx.name == "quiet":
                raise RuntimeError("aborted")
            raise OutcomeUnknownError("no answer") from ctx.reason

        for name in ("cancelled", "lost", "quiet"):
            worker.handler(name)(handle)
        async with worker:
            jobs = {
                name: await self.direct.enqueue(self.q, name=name) for name in ("cancelled", "lost", "quiet")
            }
            for _ in jobs:
                await asyncio.wait_for(started.acquire(), 10)
            beat = f"/v1/jobs/{jobs['lost'].id}/heartbeat"
            self.relay.fault = lambda path, body: REFUSED if path == beat else None
            await self.direct.cancel(jobs["cancelled"].id)
            await self.direct.cancel(jobs["quiet"].id)
            await self.done(worker)
        heard = {name: [type(error) for about, error in self.errors if about == name] for name in jobs}
        self.assertEqual(
            heard,
            {"cancelled": [OutcomeUnknownError], "lost": [OutcomeUnknownError, LeaseLostError], "quiet": []},
        )

    async def test_a_handler_does_not_start_before_its_lease_is_sure(self) -> None:
        for stops in (False, True):
            worker = self.worker(lease_ms=1000)
            self.errors.clear()
            seen: list[tuple[str, int, bool]] = []

            async def blocks(payload: object, ctx: AsyncContext) -> None:
                if ctx.attempt == 1:
                    time.sleep(1.1)  # The others of its claim get to run only after the lease.

            async def handle(
                payload: object, ctx: AsyncContext, seen: list[tuple[str, int, bool]] = seen
            ) -> None:
                seen.append((ctx.name, ctx.attempt, self.relay.count(f"/v1/jobs/{ctx.id}/heartbeat") > 0))

            worker.handler("blocks")(blocks)
            worker.handler("pay")(handle)
            worker.handler("plain")(handle)
            soon: BackoffOptions = {"kind": "fixed", "base_ms": 1}
            _, pay, plain = await self.direct.enqueue_many(
                [
                    {"queue": self.q, "name": "blocks", "backoff": soon},
                    {"queue": self.q, "name": "pay", "on_lost": "hold"},
                    {"queue": self.q, "name": "plain", "backoff": soon},
                ]
            )
            beat = f"/v1/jobs/{pay.id}/heartbeat"
            if stops:
                self.relay.fault = lambda path, body, beat=beat: "lost" if path == beat else None  # type: ignore[misc]
            async with worker:
                if stops:
                    async with asyncio.timeout(10):
                        while not self.relay.count(beat):
                            await asyncio.sleep(0.01)
                    await worker.stop(timeout=0.01)
                    # It never started, so nothing speaks against another worker.
                    self.assertEqual((await until(self.direct, pay.id, "ready")).attempt, 0)
                    self.assertNotIn("pay", [name for name, _, _ in seen])
                    await self.direct.cancel(pay.id)
                    continue
                for job in (pay, plain):
                    await until(self.direct, job.id)
            self.assertEqual(
                sorted((name, attempt > 1) for name, attempt, _ in seen), [("pay", False), ("plain", True)]
            )
            self.assertTrue(all(sure for name, _, sure in seen if name == "pay"))
            errors = [(name, type(error)) for name, error in self.errors if name in ("pay", "plain")]
            self.assertEqual(set(errors), {("plain", LeaseLostError)})

    async def test_a_result_that_is_out_when_the_lease_ends_still_counts(self) -> None:
        worker = self.worker(lease_ms=1000)
        over = asyncio.Event()

        async def later() -> None:
            await over.wait()
            await asyncio.sleep(0.05)

        def fault(path: str, body: str) -> Fault:
            if path.endswith("/heartbeat"):
                return "unanswered"  # The server renews the lease, but we never learn of it.
            return Late(later()) if path == "/v1/complete" else None

        self.relay.fault = fault

        @worker.handler("done")
        async def finish(payload: object, ctx: AsyncContext) -> str:
            loop = asyncio.get_running_loop()
            loop.create_task(ctx.wait_cancelled()).add_done_callback(lambda _: over.set())
            await asyncio.sleep(0.75)
            self.assertFalse(ctx.cancelled)
            return "paid"

        async with worker:
            job = await self.direct.enqueue(self.q, name="done")
            await self.done_after(worker, over)
            found = await until(self.direct, job.id)
        self.assertEqual((found.result, found.attempts, self.errors), ("paid", [], []))

    async def done_after(self, worker: AsyncWorker, event: asyncio.Event) -> None:
        await self.eventually("the lease ends", event)
        await self.done(worker)

    async def test_a_result_that_nobody_answers_is_given_up_after_the_lease(self) -> None:
        worker = self.worker(lease_ms=1000)
        sent = asyncio.Event()

        def fault(path: str, body: str) -> Fault:
            if path == "/v1/complete":
                sent.set()
            return "lost" if path == "/v1/complete" or "/jobs/" in path else None

        self.relay.fault = fault

        @worker.handler("done")
        async def finish(payload: object, ctx: AsyncContext) -> str:
            return "paid"

        async with worker:
            await self.direct.enqueue(self.q, name="done", max_attempts=1)
            await self.done_after(worker, sent)
        self.assertEqual([type(error) for _, error in self.errors], [LeaseLostError])

    async def test_a_proxys_size_limit_fails_only_what_is_too_large(self) -> None:
        worker = self.worker(lease_ms=1000)
        runs: Counter[str] = Counter()
        both = asyncio.Barrier(2)

        def fault(path: str, body: str) -> Fault:
            return Reply(413, "<h1>413</h1>") if path == "/v1/complete" and len(body) > 1000 else None

        self.relay.fault = fault

        async def finish(payload: object, ctx: AsyncContext) -> str:
            runs[ctx.name] += 1
            if ctx.attempt == 1:
                await both.wait()
            return "x" * (2000 if ctx.name == "big" else 1)

        worker.handler("big")(finish)
        worker.handler("small")(finish)
        async with worker:
            big, small = await self.direct.enqueue_many(
                [{"queue": self.q, "name": "big"}, {"queue": self.q, "name": "small"}]
            )
            await until(self.direct, small.id)
            await self.done(worker)
        failed = await self.direct.get_job(big.id)
        assert failed
        self.assertEqual((failed.state, runs), ("failed", Counter(["big", "small"])))
        self.assertIn("Can't save result", failed.error or "")

    async def test_stop_holds_or_puts_back(self) -> None:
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

    async def test_stop_holds_whatever_the_handler_raises_unless_it_is_final(self) -> None:
        worker = self.worker()
        started = asyncio.Semaphore(0)

        async def reraise(ctx: AsyncContext) -> None:
            ctx.check_cancelled()

        async def handle(payload: object, ctx: AsyncContext) -> None:
            started.release()
            await ctx.wait_cancelled()
            if payload == "deep":
                try:
                    try:
                        ctx.check_cancelled()
                    except WorkerStoppedError as error:
                        raise ValueError("a") from error
                except ValueError as error:
                    raise RuntimeError("b") from error
            if payload == "group":
                async with asyncio.TaskGroup() as group:
                    group.create_task(reraise(ctx))
            if payload == "later":
                raise JobError("busy", retry_in_ms=1)
            if payload == "final":
                raise JobError("the bank said no", retry=False)
            raise RuntimeError("the request was aborted")

        worker.handler("pay")(handle)
        worker.handler("plain")(handle)
        ways = ["deep", "own", "group", "later", "final"]
        batch: list[NewJob] = [
            {"queue": self.q, "name": "pay", "payload": way, "on_lost": "hold"} for way in ways
        ]
        async with worker:
            added = await self.direct.enqueue_many([*batch, {"queue": self.q, "name": "plain"}])
            for _ in added:
                await asyncio.wait_for(started.acquire(), 10)
            await worker.stop(timeout=0.01)
        states = [job.state for item in added if (job := await self.direct.get_job(item.id))]
        self.assertEqual(states, ["held", "held", "held", "held", "failed", "scheduled"])

    async def test_a_network_break_ends_only_an_ordinary_job(self) -> None:
        worker = self.worker(lease_ms=1000)
        started = asyncio.Semaphore(0)
        finish, stopped = asyncio.Event(), asyncio.Event()
        steps: list[str] = []
        undisturbed: list[bool] = []
        said: list[object] = []
        loop = asyncio.get_running_loop()

        async def step(ctx: AsyncContext) -> str:
            await ctx.step("charge", lambda: steps.append(ctx.name))
            undisturbed.append(not ctx.cancelled)
            return "paid"

        @worker.handler("pay")
        async def pay(payload: object, ctx: AsyncContext) -> str:
            started.release()
            await finish.wait()
            return await step(ctx)

        @worker.handler("sync")
        def sync(payload: object, ctx: Context) -> str:
            loop.call_soon_threadsafe(started.release)
            asyncio.run_coroutine_threadsafe(finish.wait(), loop).result(20)
            ctx.step("charge", lambda: steps.append(ctx.name))
            said.append(ctx.on_lost)
            return "paid"

        @worker.handler("plain")
        async def plain(payload: object, ctx: AsyncContext) -> str:
            started.release()
            said.append(ctx.on_lost)
            await ctx.wait_cancelled()
            self.assertIsInstance(ctx.reason, LeaseLostError)
            stopped.set()
            return await step(ctx)

        async with worker:
            kept = await self.direct.enqueue(self.q, name="pay", on_lost="hold")
            other = await self.direct.enqueue(self.q, name="sync", on_lost="hold")
            lost = await self.direct.enqueue(self.q, name="plain", max_attempts=1)
            for _ in range(3):
                await asyncio.wait_for(started.acquire(), 10)
            self.relay.fault = lambda path, body: "lost"
            await until(self.direct, kept.id, "held")
            await until(self.direct, other.id, "held")
            await until(self.direct, lost.id, "failed")
            await self.eventually("the ordinary one stops", stopped)
            finish.set()
            await asyncio.sleep(0.4)
            self.assertEqual(steps, [], "a step started on a lease that nobody confirmed")
            self.relay.fault = lambda path, body: None
            for job_id in (kept.id, other.id):
                job = await until(self.direct, job_id)
                self.assertEqual((job.result, job.attempt, job.attempts), ("paid", 1, []))
        self.assertEqual((sorted(steps), undisturbed, said), (["pay", "sync"], [True], ["retry", "hold"]))
        self.assertEqual([name for name, error in self.errors if name in ("pay", "sync")], [])

    async def cut_off(self) -> str:
        """Start a job that is held when its worker is lost, and cut the network until it is held."""
        job = await self.direct.enqueue(self.q, name="pay", on_lost="hold")
        self.relay.fault = lambda path, body: "lost" if "/jobs/" in path or path == "/v1/complete" else None
        await until(self.direct, job.id, "held")
        return job.id

    async def test_a_finished_result_is_sent_until_the_network_is_back(self) -> None:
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

    async def test_a_job_held_by_its_lease_still_gets_the_handlers_own_words(self) -> None:
        worker = self.worker(lease_ms=1000)
        finish = asyncio.Event()

        @worker.handler("pay")
        async def pay(payload: object, ctx: AsyncContext) -> None:
            await finish.wait()
            raise OutcomeUnknownError("the bank did not answer")

        async with worker:
            job_id = await self.cut_off()
            finish.set()
            async with asyncio.timeout(10):
                while self.relay.count(f"/v1/jobs/{job_id}/fail") < 2:
                    await asyncio.sleep(0.02)
            self.relay.fault = lambda path, body: None
            await self.done(worker)
        job = await self.direct.get_job(job_id)
        assert job
        self.assertEqual(
            (job.state, [type(error) for _, error in self.errors]), ("held", [OutcomeUnknownError])
        )
        self.assertIn("the bank did not answer", job.error or "")

    async def test_a_settled_job_ends_its_handler(self) -> None:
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

    async def test_a_traceparent_goes_with_a_job(self) -> None:
        c, q = self.client, self.q
        other = TRACE[:-1] + "0"
        first = await c.enqueue(q, traceparent=TRACE, unique_key="k", delay_ms=60000)
        job = await c.get_job(first.id)
        self.assertEqual(job and job.traceparent, TRACE)
        await c.enqueue(q, traceparent=other, unique_key="k", on_duplicate="replace")
        added = await c.enqueue_many_then(
            [{"queue": q, "traceparent": TRACE}, {"queue": q, "traceparent": None}],
            {"queue": q, "traceparent": other},
        )
        seen: dict[str, str | None] = {}
        done = asyncio.Event()
        worker = self.worker()

        @worker.handler()
        async def handle(payload: object, ctx: AsyncContext) -> None:
            seen[ctx.id] = ctx.traceparent
            if len(seen) == 4:
                done.set()

        async with worker:
            await self.eventually("all ran", done)
        ids = [job.id for job in [first, *added.jobs, added.then]]
        self.assertEqual([seen[job_id] for job_id in ids], [other, TRACE, None, other])
        self.assertEqual({job.traceparent for job in await c.list_jobs(queue=q)}, {other, TRACE, None})
        for call in (
            c.enqueue(q, traceparent="nonsense"),
            c.put_schedule("s", {"queue": q, "traceparent": TRACE}, every_ms=60000),
        ):
            with self.assertRaises(SystoleError) as refused:
                await call
            self.assertEqual(refused.exception.code, "invalid")

    async def test_a_redacted_job_keeps_its_place_but_not_its_content(self) -> None:
        c, q = self.client, self.q
        job_id = (await c.enqueue(q, "private", backoff={"kind": "fixed", "base_ms": 1})).id
        with self.assertRaises(SystoleError) as early:
            await c.redact(job_id)
        self.assertEqual(early.exception.code, "conflict")
        worker = self.worker()

        @worker.handler()
        async def handle(payload: object, ctx: AsyncContext) -> str:
            await ctx.step("s", lambda: "private")
            if ctx.attempt == 1:
                raise ValueError("private")
            return "private"

        async with worker:
            self.assertFalse((await until(c, job_id)).redacted)
        lost = ["unanswered"]
        self.relay.fault = lambda path, body: cast(Fault, lost.pop()) if lost else None
        # The first try worked, and the second changes nothing.
        self.assertEqual(await c.redact(job_id), "completed")
        job = await c.get_job(job_id)
        assert job
        self.assertEqual((job.redacted, job.state), (True, "completed"))
        self.assertEqual((job.payload, job.result, job.error, job.steps), (None, None, None, []))
        self.assertEqual([attempt.error for attempt in job.attempts], [""])
        self.assertEqual([job.redacted for job in await c.list_jobs(queue=q)], [True])
        for call, code in ((c.retry(job_id), "conflict"), (c.redact("999999"), "not_found")):
            with self.assertRaises(SystoleError) as refused:
                await call
            self.assertEqual(refused.exception.code, code)

    async def test_a_queue_keeps_and_redacts_its_jobs(self) -> None:
        c, q = self.client, self.q
        await c.update_queue(q, keep_done_ms=1_000_000, keep_failed_ms=2_000_000, redact_after_ms=0)
        await c.update_queue(q, max_active=3)  # What isn't named stays.
        [queue] = await c.list_queues()
        self.assertEqual(
            (queue.keep_done_ms, queue.keep_failed_ms, queue.redact_after_ms), (1_000_000, 2_000_000, 0)
        )
        job_id = (await c.enqueue(q, 1)).id
        ran: list[object] = []
        worker = self.worker()

        @worker.handler()
        async def handle(payload: object, ctx: AsyncContext) -> str:
            ran.append(payload)
            return "gone"

        async with worker:
            job = await until(c, job_id)
        self.assertEqual((job.result, job.payload, job.redacted), (None, None, True))
        self.assertEqual((ran, self.errors), ([1], []))
        await c.update_queue(q, keep_done_ms=None, keep_failed_ms=None, redact_after_ms=None)
        queue = await c.get_queue(q)
        self.assertEqual((queue.keep_done_ms, queue.keep_failed_ms, queue.redact_after_ms), (None,) * 3)

    async def test_exactly_1_mib_fits(self) -> None:
        c, q = self.direct, self.q
        text = "x" * (1024 * 1024 - 2)
        ids = [job.id for job in await asyncio.gather(c.enqueue(q, text), c.enqueue(q, text))]
        ids += [job.id for job in await c.enqueue_many([{"queue": q, "payload": text}])]
        ids += [(await c.enqueue(q, text, on_lost="hold")).id]
        with self.assertRaises(SystoleError):
            await c.enqueue(q, text + "x")
        worker = AsyncWorker(c, [q])

        @worker.handler()
        async def handle(payload: object, ctx: AsyncContext) -> JSON:
            return await ctx.step("s", lambda: payload)

        async with worker:
            for job_id in ids:
                self.assertEqual((await until(c, job_id)).result, text)

            @worker.handler("larger")
            async def larger(payload: object, ctx: AsyncContext) -> str:
                return text + "x"

            job = await until(c, (await c.enqueue(q, name="larger")).id, "failed")
            self.assertIn("larger than 1 MiB", job.error or "")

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
            self.assertIsNone(ctx.on_lost)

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
        self.assertEqual((job.traceparent, job.redacted), (None, False))
        self.assertEqual(len(await c.list_jobs(queue="q")), 2)
        queue = await c.get_queue("q")
        self.assertIsNone(queue.oldest_ready_at)
        counts = queue.counts
        self.assertEqual((counts.completed, counts.held, counts.blocked), (1, 0, 0))
        self.assertEqual((queue.keep_done_ms, queue.keep_failed_ms, queue.redact_after_ms), (None,) * 3)
        with self.assertRaises(SystoleError) as large:
            await c.enqueue("q", "x" * 1024 * 1024)
        self.assertEqual(large.exception.status, 413)
        with self.assertRaises(SystoleError) as missing:
            await c.redact(good.id)
        self.assertEqual(missing.exception.code, "not_found")
        for call in (
            c.enqueue("q", traceparent=TRACE),
            c.update_queue("q", redact_after_ms=0),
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
