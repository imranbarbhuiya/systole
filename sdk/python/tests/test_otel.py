"""Tracing with the real OpenTelemetry SDK against the real server."""

import asyncio
import json
import logging
import subprocess
import sys
import threading
import unittest
from collections.abc import Callable
from typing import Any, cast
from unittest.mock import patch
from uuid import uuid4

from aiohttp import ClientSession
from aiohttp.test_utils import TestServer

from systole_client import (
    JSON,
    AsyncClient,
    AsyncContext,
    AsyncWorker,
    Client,
    Context,
    JobError,
    OutcomeUnknownError,
    SystoleError,
    Worker,
)
from tests.relay import Relay
from tests.server import TOKEN, server
from tests.test_server import BINARY, until

try:
    from opentelemetry import context as contexts
    from opentelemetry import trace
    from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
    from opentelemetry.sdk.trace.sampling import ALWAYS_OFF
    from opentelemetry.trace import SpanKind, StatusCode

    from systole_client.otel import OpenTelemetry
except ImportError:
    raise unittest.SkipTest("Install opentelemetry-sdk to test tracing") from None

GIVEN = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"


def header(span: ReadableSpan) -> str:
    c = span.get_span_context()
    assert c
    return f"00-{c.trace_id:032x}-{c.span_id:016x}-{int(c.trace_flags):02x}"


def own(span: ReadableSpan) -> int:
    context = span.get_span_context()
    assert context
    return context.span_id


def parent(span: ReadableSpan) -> int | None:
    return span.parent.span_id if span.parent else None


@unittest.skipUnless(BINARY, "Set SYSTOLE_BIN to test the server")
class Tracing(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        asyncio.get_running_loop().set_debug(False)
        self.q = "test-" + uuid4().hex
        self.url = self.enterContext(server(BINARY))
        self.exporter = InMemorySpanExporter()
        self.provider = TracerProvider()
        self.provider.add_span_processor(SimpleSpanProcessor(self.exporter))
        self.app = self.provider.get_tracer("app")
        self.tracing = OpenTelemetry(self.provider)
        self.client = await self.enterAsyncContext(AsyncClient(self.url, token=TOKEN, tracing=self.tracing))

    def spans(self, name: str | None = None) -> list[ReadableSpan]:
        return [s for s in self.exporter.get_finished_spans() if name in (None, s.name)]

    def attempts(self, queue: str | None = None) -> list[ReadableSpan]:
        return self.spans(f"process {queue or self.q}")

    def outcomes(self, queue: str | None = None) -> list[object]:
        return [(s.attributes or {})["systole.job.outcome"] for s in self.attempts(queue)]

    def worker(self, queue: str | None = None, **options: Any) -> AsyncWorker:
        client = options.pop("client", self.client)
        options.setdefault("on_error", lambda error, job: None)
        worker = AsyncWorker(client, [queue or self.q], **options)
        self.addAsyncCleanup(worker.stop, 0)
        return worker

    async def eventually(self, what: str, ready: Callable[[], bool]) -> None:
        try:
            async with asyncio.timeout(10):
                while not ready():
                    await asyncio.sleep(0.005)
        except TimeoutError:
            self.fail(what)

    def operation(self, name: str) -> dict[str, object]:
        return {
            "messaging.system.name": "systole",
            "messaging.operation.name": name,
            "messaging.operation.type": name,
            "messaging.destination.name": self.q,
            "server.address": "127.0.0.1",
            "server.port": int(self.url.rsplit(":", 1)[1]),
        }

    def assert_no_error(self, *spans: ReadableSpan) -> None:
        for span in spans:
            self.assertEqual((span.status.status_code, list(span.events)), (StatusCode.UNSET, []), span.name)
            self.assertNotIn("error.type", span.attributes or {})

    async def test_a_trace_goes_into_the_handler(self) -> None:
        with self.app.start_as_current_span("request"):
            job = await self.client.enqueue(self.q, 1, name="mail")
        worker = self.worker(name="w1")
        given: list[str | None] = []

        @worker.handler("mail")
        async def mail(payload: object, ctx: AsyncContext) -> None:
            given.append(ctx.traceparent)
            with self.app.start_as_current_span("own work"):
                pass

            async def charge() -> None:
                with self.app.start_as_current_span("bank"):
                    await asyncio.sleep(0)

            await ctx.step("charge", charge)

        async with worker:
            await self.eventually("the attempt ends", lambda: len(self.attempts()) == 1)
        [request], [send], [attempt] = self.spans("request"), self.spans(f"send {self.q}"), self.attempts()
        [work], [step], [bank] = self.spans("own work"), self.spans("step charge"), self.spans("bank")
        self.assertEqual(len(self.spans()), 6)
        self.assertEqual(len({s.context.trace_id for s in self.spans() if s.context}), 1)
        self.assertEqual((parent(send), parent(attempt)), (own(request), own(send)))
        self.assertEqual((parent(work), parent(step), parent(bank)), (own(attempt), own(attempt), own(step)))
        self.assertEqual(
            (send.kind, attempt.kind, step.kind), (SpanKind.PRODUCER, SpanKind.CONSUMER, SpanKind.INTERNAL)
        )
        assert attempt.parent
        self.assertTrue(attempt.parent.is_remote)
        found = await self.client.get_job(job.id)
        self.assertEqual((given, found and found.traceparent), ([header(send)], header(send)))
        about = {"messaging.message.id": job.id, "systole.job.name": "mail"}
        self.assertEqual(dict(send.attributes or {}), {**self.operation("send"), **about})
        self.assertEqual(
            dict(attempt.attributes or {}),
            {
                **self.operation("process"),
                **about,
                "messaging.client.id": "w1",
                "systole.job.attempt": 1,
                "systole.job.outcome": "completed",
            },
        )
        self.assertEqual(dict(step.attributes or {}), {"systole.step.key": "charge"})
        self.assert_no_error(*self.spans())

    async def test_threads_join_the_trace(self) -> None:
        inside: list[int] = []

        def run() -> None:
            with Client(self.url, token=TOKEN, tracing=self.tracing) as client:
                with self.app.start_as_current_span("request"):
                    client.enqueue(self.q)
                worker = Worker(client, [self.q])
                done = threading.Event()

                @worker.handler()
                def handle(payload: object, ctx: Context) -> None:
                    inside.append(trace.get_current_span().get_span_context().span_id)

                    def step() -> None:
                        inside.append(trace.get_current_span().get_span_context().span_id)

                    ctx.step("s", step)
                    # A thread without the context of the handler.
                    thread = threading.Thread(target=lambda: ctx.step("other", lambda: None))
                    thread.start()
                    thread.join()
                    done.set()

                with worker:
                    self.assertTrue(done.wait(10))

        await asyncio.to_thread(run)
        [attempt], [step], [other] = self.attempts(), self.spans("step s"), self.spans("step other")
        self.assertEqual(inside, [own(attempt), own(step)])
        self.assertEqual((parent(step), parent(other)), (own(attempt), own(attempt)))
        self.assertEqual(parent(attempt), own(self.spans(f"send {self.q}")[0]))
        self.assertEqual(parent(self.spans(f"send {self.q}")[0]), own(self.spans("request")[0]))

    async def test_jobs_that_share_a_request_keep_their_own_trace(self) -> None:
        relay = Relay(self.url, await self.enterAsyncContext(ClientSession()))
        proxy = await self.enterAsyncContext(TestServer(relay.app))
        url = str(proxy.make_url("/"))
        client = await self.enterAsyncContext(AsyncClient(url, token=TOKEN, tracing=self.tracing))

        async def request(n: int) -> str:
            with self.app.start_as_current_span(f"request {n}"):
                return (await client.enqueue(self.q, n)).id

        ids = await asyncio.gather(*map(request, range(3)))
        self.assertEqual([path for path, _ in relay.sent], ["/v1/jobs/batch"])
        sends = {(s.attributes or {})["messaging.message.id"]: s for s in self.spans(f"send {self.q}")}
        for n, job_id in enumerate(ids):
            job = await self.client.get_job(job_id)
            assert job
            self.assertEqual(job.traceparent, header(sends[job_id]))
            self.assertEqual(parent(sends[job_id]), own(self.spans(f"request {n}")[0]))

    async def test_a_batch_links_to_a_span_for_each_job(self) -> None:
        q = self.q
        with self.app.start_as_current_span("request"):
            added = await self.client.enqueue_many_then(
                [{"queue": q, "name": "a"}, {"queue": q}, {"queue": q, "traceparent": GIVEN}], {"queue": q}
            )
        creates, [send] = self.spans(f"create {q}"), self.spans(f"send {q}")
        first, second, given = added.jobs
        self.assertEqual(
            [dict(s.attributes or {}) for s in creates],
            [
                {**self.operation("create"), "messaging.message.id": first.id, "systole.job.name": "a"},
                {**self.operation("create"), "messaging.message.id": second.id},
                {**self.operation("create"), "messaging.message.id": added.then.id},
            ],
        )
        self.assertEqual({s.kind for s in creates}, {SpanKind.PRODUCER})
        self.assertEqual(send.kind, SpanKind.CLIENT)
        self.assertEqual(
            dict(send.attributes or {}), {**self.operation("send"), "messaging.batch.message_count": 4}
        )
        self.assertEqual([link.context.span_id for link in send.links], [own(s) for s in creates])
        self.assertEqual({parent(s) for s in [*creates, send]}, {own(self.spans("request")[0])})
        stored = [await self.client.get_job(job.id) for job in [first, second, given, added.then]]
        self.assertEqual(
            [job and job.traceparent for job in stored],
            [header(creates[0]), header(creates[1]), GIVEN, header(creates[2])],
        )
        await self.client.enqueue_many([{"queue": q}, {"queue": q + "-2"}])
        self.assertNotIn("messaging.destination.name", self.spans("send")[0].attributes or {})

    async def test_a_given_traceparent_wins_and_an_unsampled_one_goes_on(self) -> None:
        c, q = self.client, self.q
        with self.app.start_as_current_span("request"):
            job = await c.enqueue(q, traceparent=GIVEN)
            await c.enqueue_many([{"queue": q, "traceparent": GIVEN}])
        self.assertEqual([s.name for s in self.spans()], ["request"])
        found = await c.get_job(job.id)
        self.assertEqual(found and found.traceparent, GIVEN)
        worker = self.worker()
        worker.handler()(lambda payload, ctx: None)
        async with worker:
            await self.eventually("both end", lambda: len(self.attempts()) == 2)
        for span in self.attempts():
            assert span.parent
            self.assertEqual(f"00-{span.parent.trace_id:032x}-{span.parent.span_id:016x}-01", GIVEN)

        off = OpenTelemetry(TracerProvider(sampler=ALWAYS_OFF))
        quiet = await self.enterAsyncContext(AsyncClient(self.url, token=TOKEN, tracing=off))
        with self.app.start_as_current_span("request") as request:
            job = await quiet.enqueue(q + "-off", traceparent=None)
        found = await c.get_job(job.id)
        assert found and found.traceparent
        _, trace_id, span_id, flags = found.traceparent.split("-")
        self.assertEqual((int(trace_id, 16), int(flags, 16) & 1), (request.get_span_context().trace_id, 0))
        self.assertNotEqual(int(span_id, 16), request.get_span_context().span_id)

    async def test_a_failed_attempt_is_an_error_and_the_next_joins_the_trace(self) -> None:
        job = await self.client.enqueue(self.q, backoff={"kind": "fixed", "base_ms": 1})
        worker = self.worker()

        @worker.handler()
        async def handle(payload: object, ctx: AsyncContext) -> None:
            if ctx.attempt == 1:
                raise LookupError("too far")

        async with worker:
            await until(self.client, job.id)
            await self.eventually("two attempts end", lambda: len(self.attempts()) == 2)
        first, second = self.attempts()
        self.assertEqual(self.outcomes(), ["failed", "completed"])
        self.assertEqual([(s.attributes or {})["systole.job.attempt"] for s in (first, second)], [1, 2])
        self.assertEqual((first.status.status_code, first.status.description), (StatusCode.ERROR, "too far"))
        self.assertEqual((first.attributes or {})["error.type"], "LookupError")
        [event] = first.events
        self.assertEqual(
            (event.name, (event.attributes or {})["exception.message"]), ("exception", "too far")
        )
        self.assertEqual({parent(first), parent(second)}, {own(self.spans(f"send {self.q}")[0])})
        self.assert_no_error(second)

    async def test_a_waiting_workflow_is_one_trace(self) -> None:
        job = await self.client.enqueue(self.q)
        worker = self.worker()

        @worker.handler()
        async def handle(payload: object, ctx: AsyncContext) -> None:
            await ctx.step("once", lambda: 1)
            await ctx.sleep("nap", 300)
            await ctx.wait_for_signal("go", 60000)

        async with worker:
            await self.eventually("it waits", lambda: "waiting" in self.outcomes())
            await self.client.signal(job.id, "go")
            await until(self.client, job.id)
            await self.eventually("the last one ends", lambda: len(self.attempts()) == 3)
        self.assertEqual(self.outcomes(), ["sleeping", "waiting", "completed"])
        self.assertEqual(len(self.spans("step once")), 1)
        self.assertEqual(len({s.context.trace_id for s in self.spans() if s.context}), 1)
        self.assertEqual({parent(s) for s in self.attempts()}, {own(self.spans(f"send {self.q}")[0])})
        self.assert_no_error(*self.spans())

    async def test_steps_that_fail_or_are_told_to_stop(self) -> None:
        job = await self.client.enqueue(self.q)
        worker = self.worker(lease_ms=1000)
        waits = asyncio.Event()

        @worker.handler()
        async def handle(payload: object, ctx: AsyncContext) -> None:
            def bad() -> None:
                raise TypeError("no")

            with self.assertRaises(TypeError):
                await ctx.step("bad", bad)

            async def cut() -> None:
                waits.set()
                await ctx.wait_cancelled()
                ctx.check_cancelled()

            await ctx.step("cut", cut)

        async with worker:
            await asyncio.wait_for(waits.wait(), 10)
            await self.client.cancel(job.id)
            await self.eventually("the attempt ends", lambda: len(self.attempts()) == 1)
        [step] = self.spans("step bad")
        self.assertEqual((step.status.status_code, step.status.description), (StatusCode.ERROR, "no"))
        self.assertEqual(((step.attributes or {})["error.type"], len(step.events)), ("TypeError", 1))
        self.assertEqual(self.outcomes(), ["cancelled"])
        self.assert_no_error(*self.spans("step cut"), *self.attempts())

    async def test_held_lost_and_released_jobs_are_no_errors(self) -> None:
        held, lost, released, stuck = queues = [
            f"{self.q}-{n}" for n in ("held", "lost", "released", "stuck")
        ]
        for q in queues:
            await self.client.enqueue(q)

        async def unsure(payload: object, ctx: AsyncContext) -> None:
            raise OutcomeUnknownError("who knows")

        async def patient(payload: object, ctx: AsyncContext) -> None:
            await ctx.wait_cancelled()
            ctx.check_cancelled()

        async def stubborn(payload: object, ctx: AsyncContext) -> None:
            await asyncio.sleep(60)

        relay = Relay(self.url, await self.enterAsyncContext(ClientSession()))
        relay.fault = lambda path, body: "lost" if path.endswith("/heartbeat") else None
        proxy = await self.enterAsyncContext(TestServer(relay.app))
        cut = await self.enterAsyncContext(
            AsyncClient(str(proxy.make_url("/")), token=TOKEN, tracing=self.tracing)
        )
        workers = {
            held: self.worker(held),
            lost: self.worker(lost, client=cut, lease_ms=1000),
            released: self.worker(released),
            stuck: self.worker(stuck),
        }
        for q, handler in zip(queues, (unsure, patient, patient, stubborn), strict=True):
            workers[q].handler()(handler)
            await workers[q].start()
        await self.eventually("one is held", lambda: self.outcomes(held) != [])
        await self.eventually("one is lost", lambda: self.outcomes(lost) != [])
        await self.eventually("both run", lambda: workers[released].running + workers[stuck].running == 2)
        await asyncio.gather(workers[released].stop(0), workers[stuck].stop(0))
        self.assertEqual(
            [self.outcomes(q) for q in queues], [["held"], ["lease_lost"], ["released"], ["lease_lost"]]
        )
        for q in queues:
            self.assert_no_error(*self.attempts(q))

    async def test_a_refused_request_is_an_error(self) -> None:
        with self.assertRaises(SystoleError):
            await self.client.enqueue(self.q, priority=1000)
        with self.assertRaises(SystoleError):
            await self.client.enqueue_many([{"queue": self.q, "priority": 1000}, {"queue": self.q}])
        self.assertEqual(
            [(s.name.split()[0], (s.attributes or {})["error.type"], len(s.events)) for s in self.spans()],
            [
                ("send", "invalid", 1),
                ("create", "invalid", 0),
                ("create", "invalid", 0),
                ("send", "invalid", 1),
            ],
        )
        self.assertEqual({s.status.status_code for s in self.spans()}, {StatusCode.ERROR})

    async def test_nothing_private_is_in_a_span(self) -> None:
        def refuse(value: JSON) -> object:
            if value == "SECRET-bad":
                raise ValueError(f"unexpected {value}")
            return value

        plain = await self.enterAsyncContext(AsyncClient(self.url, token=TOKEN))
        client = await self.enterAsyncContext(
            AsyncClient(self.url, token=TOKEN, tracing=self.tracing, validators={"": refuse})
        )
        job = await client.enqueue(
            self.q, "SECRET-payload", unique_key="SECRET-key", group="SECRET-group", unique_for_ms=60000
        )
        await client.enqueue_many([{"queue": self.q, "payload": "SECRET-2", "unique_key": "SECRET-key-2"}])
        bad = await plain.enqueue(self.q, "SECRET-bad")
        worker = self.worker(client=client)

        @worker.handler()
        async def handle(payload: object, ctx: AsyncContext) -> str:
            await ctx.step("s", lambda: "SECRET-step")
            return "SECRET-result"

        async with worker:
            self.assertEqual((await until(self.client, job.id)).result, "SECRET-result")
            self.assertIn("SECRET-bad", (await until(self.client, bad.id, "failed")).error or "")
            await self.eventually("all end", lambda: len(self.attempts()) == 3)
        self.assertEqual(sorted(map(str, self.outcomes())), ["completed", "completed", "failed"])
        text = "".join(json.dumps(json.loads(s.to_json())) for s in self.spans())
        self.assertIn(self.q, text)
        self.assertNotIn("SECRET", text)

    async def survives(self, provider: trace.TracerProvider) -> None:
        """A job, a step and a failure run once, whatever the tracer does."""
        q = "test-" + uuid4().hex
        client = await self.enterAsyncContext(
            AsyncClient(self.url, token=TOKEN, tracing=OpenTelemetry(provider))
        )
        errors: list[Exception] = []
        worker = self.worker(q, client=client, on_error=lambda error, job: errors.append(error))
        ran: list[str] = []

        @worker.handler("ok")
        async def ok(payload: object, ctx: AsyncContext) -> JSON:
            ran.append("ok")
            return await ctx.step("s", lambda: ran.append("step"))

        @worker.handler("bad")
        def bad(payload: object, ctx: Context) -> None:
            ran.append("bad")
            raise JobError("on purpose", retry=False)

        async with worker:
            first = await client.enqueue(q, name="ok")
            [second] = await client.enqueue_many([{"queue": q, "name": "bad"}])
            await until(self.client, first.id)
            failed = await until(self.client, second.id, "failed")
        self.assertEqual((sorted(ran), len(failed.attempts)), (["bad", "ok", "step"], 1))
        self.assertIn("on purpose", failed.error or "")
        self.assertEqual((len(errors), len(await self.client.list_jobs(queue=q))), (1, 2))

    async def test_a_tracer_that_raises_harms_no_job(self) -> None:
        class Broken:
            def __init__(self, *working: str):
                self.working = working

            def __getattr__(self, name: str) -> object:
                def call(*args: object, **options: object) -> object:
                    if name in self.working:
                        return self
                    raise RuntimeError(f"broken {name}")

                return call

        logger = logging.getLogger("systole_client.otel")
        for working in ((), ("get_tracer",), ("get_tracer", "start_span")):
            with self.subTest(working), self.assertLogs(logger) as logs:
                await self.survives(cast(trace.TracerProvider, Broken(*working)))
            self.assertGreater(len(logs.records), 3)

    async def test_a_tracer_that_returns_no_span_harms_no_job(self) -> None:
        class Nonsense:
            def __init__(self, span: object):
                self.span = span

            def get_tracer(self, *args: object, **options: object) -> object:
                return self

            def start_span(self, *args: object, **options: object) -> object:
                return self.span

        for span in (None, object()):
            with self.subTest(span), self.assertLogs("systole_client.otel"):
                await self.survives(cast(trace.TracerProvider, Nonsense(span)))

    async def test_a_broken_context_harms_no_job(self) -> None:
        def broken(*args: object) -> None:
            raise RuntimeError("broken context")

        for name in ("attach", "detach"):
            logs = self.assertLogs("systole_client.otel")
            with self.subTest(name), patch.object(contexts, name, broken), logs:
                await self.survives(self.provider)

    async def test_without_tracing_nothing_changes(self) -> None:
        plain = await self.enterAsyncContext(AsyncClient(self.url, token=TOKEN))
        with self.app.start_as_current_span("request"):
            job = await plain.enqueue(self.q)
            await plain.enqueue_many([{"queue": self.q}])
        self.assertEqual({j.traceparent for j in await plain.list_jobs(queue=self.q)}, {None})
        self.assertEqual([s.name for s in self.spans()], ["request"])
        # The attempt of a job without a trace starts one, whatever is active where the worker starts.
        worker = self.worker()
        worker.handler()(lambda payload, ctx: None)
        with self.app.start_as_current_span("start"):
            await worker.start()
        await until(plain, job.id)
        await self.eventually("both end", lambda: len(self.attempts()) == 2)
        self.assertEqual([s.parent for s in self.attempts()], [None, None])

    def test_the_package_does_not_need_opentelemetry(self) -> None:
        code = "import sys, systole_client; sys.exit('opentelemetry' in sys.modules)"
        self.assertEqual(subprocess.run([sys.executable, "-c", code], check=False).returncode, 0)
