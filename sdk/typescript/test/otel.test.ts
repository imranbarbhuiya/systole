// Tracing with the real OpenTelemetry SDK against the real server.
import assert from "node:assert/strict";
import { after, beforeEach, test, type TestContext } from "node:test";
import { SpanKind, SpanStatusCode, TraceFlags, context, diag, trace, type Tracer, type TracerProvider } from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import {
  AlwaysOffSampler,
  BasicTracerProvider,
  InMemorySpanExporter,
  SimpleSpanProcessor,
  type ReadableSpan,
} from "@opentelemetry/sdk-trace-base";
import { JobError, OutcomeUnknownError, Systole, SystoleError, defineJobs, type StandardSchema, type SystoleOptions } from "../src/index.ts";
import { openTelemetry } from "../src/otel.ts";
import { Network, finished, newQueue, sleep, until, work } from "./harness.ts";
import { Server, binary } from "./server.ts";

const real = { skip: binary === "" ? "needs SYSTOLE_TEST_SERVER, the path of the systole program" : false, timeout: 60_000 };
const server = new Server();
if (!real.skip) await server.start();
after(() => server.remove());

const exporter = new InMemorySpanExporter();
const provider = new BasicTracerProvider({ spanProcessors: [new SimpleSpanProcessor(exporter)] });
const app = provider.getTracer("app");
context.setGlobalContextManager(new AsyncLocalStorageContextManager());
beforeEach(() => exporter.reset());

const fast = { kind: "fixed", baseMs: 1 } as const;
const GIVEN = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

function connect(options: SystoleOptions & { provider?: TracerProvider; network?: Network } = {}): Systole {
  const { provider: tracerProvider = provider, network = new Network(), ...rest } = options;
  return new Systole({ url: server.url, token: "", fetch: network.fetch, tracing: openTelemetry({ tracerProvider }), ...rest });
}

const spans = (name?: string): ReadableSpan[] => exporter.getFinishedSpans().filter((span) => name === undefined || span.name === name);
const outcomes = (queue: string) => spans(`process ${queue}`).map((span) => span.attributes["systole.job.outcome"]);
const parentOf = (span: ReadableSpan | undefined) => span?.parentSpanContext?.spanId;
const header = (span: ReadableSpan | undefined) => {
  const { traceId, spanId, traceFlags } = span!.spanContext();
  return `00-${traceId}-${spanId}-0${traceFlags}`;
};
const inSpan = <T>(name: string, fn: () => Promise<T>) =>
  app.startActiveSpan(name, async (span) => {
    try {
      return await fn();
    } finally {
      span.end();
    }
  });
/** What every span of the client has. */
const operation = (name: string, type = name) => ({
  "messaging.system.name": "systole",
  "messaging.operation.name": name,
  "messaging.operation.type": type,
  "server.address": "127.0.0.1",
  "server.port": Number(new URL(server.url).port),
});
const notError = (span: ReadableSpan) => {
  assert.equal(span.status.code, SpanStatusCode.UNSET);
  assert.deepEqual(span.events, []);
  assert.equal(span.attributes["error.type"], undefined);
};

test("a job's trace goes from the caller through its producer span into the handler", real, async (t) => {
  const client = connect();
  const queue = newQueue();
  let inHandler: string | undefined;
  let given: string | null | undefined;
  const { id } = await inSpan("request", () => client.enqueue({ queue, name: "mail", payload: 1 }));
  work(t, client, {
    queues: [queue],
    name: "w1",
    handlers: {
      mail: async (_, ctx) => {
        given = ctx.traceparent;
        inHandler = trace.getActiveSpan()?.spanContext().spanId;
        await inSpan("own work", async () => {});
        await ctx.step("charge", () => inSpan("bank", () => sleep(1)));
      },
    },
  });
  await until("the attempt ends", () => spans(`process ${queue}`).length === 1);

  const [request] = spans("request");
  const [send] = spans(`send ${queue}`);
  const [attempt] = spans(`process ${queue}`);
  const [step] = spans("step charge");
  assert.equal(spans().length, 6);
  assert.deepEqual(spans().map((span) => span.spanContext().traceId), Array(6).fill(request!.spanContext().traceId));
  assert.deepEqual([parentOf(send), parentOf(attempt)], [request!.spanContext().spanId, send!.spanContext().spanId]);
  assert.deepEqual([send!.kind, attempt!.kind, step!.kind], [SpanKind.PRODUCER, SpanKind.CONSUMER, SpanKind.INTERNAL]);
  assert.equal(given, header(send));
  assert.equal((await client.jobs.get(id))?.traceparent, header(send));
  assert.equal(attempt!.parentSpanContext?.isRemote, true);
  assert.equal(inHandler, attempt!.spanContext().spanId);
  assert.deepEqual([parentOf(spans("own work")[0]), parentOf(step)], [inHandler, inHandler]);
  assert.equal(parentOf(spans("bank")[0]), step!.spanContext().spanId);

  const job = { "messaging.destination.name": queue, "messaging.message.id": id, "systole.job.name": "mail" };
  assert.deepEqual(send!.attributes, { ...operation("send"), ...job });
  assert.deepEqual(attempt!.attributes, { ...operation("process"), ...job, "messaging.client.id": "w1", "systole.job.attempt": 1, "systole.job.outcome": "completed" });
  assert.deepEqual(step!.attributes, { "systole.step.key": "charge" });
  spans().forEach(notError);
});

test("jobs added at the same time share a request and keep their own trace", real, async () => {
  const network = new Network();
  const client = connect({ network });
  const queue = newQueue();
  const added = await Promise.all([1, 2, 3].map((n) => inSpan(`request ${n}`, () => client.enqueue({ queue, payload: n }))));
  assert.deepEqual(network.sent.map(({ path }) => path), ["/v1/jobs/batch"]);
  for (const [i, { id }] of added.entries()) {
    const send = spans(`send ${queue}`).find((span) => span.attributes["messaging.message.id"] === id);
    assert.equal(parentOf(send), spans(`request ${i + 1}`)[0]!.spanContext().spanId);
    assert.equal((await client.jobs.get(id))?.traceparent, header(send));
  }
});

test("each job of a batch has a span that the request links to", real, async () => {
  const client = connect();
  const queue = newQueue();
  const { jobs, then } = await inSpan("request", () =>
    client.enqueueManyThen([{ queue, name: "a" }, { queue, name: "b" }, { queue, traceparent: GIVEN }], { queue, name: "last" }),
  );
  const creates = spans(`create ${queue}`);
  const [send] = spans(`send ${queue}`);
  const request = spans("request")[0]!.spanContext().spanId;
  assert.deepEqual(creates.map((span) => [span.kind, span.attributes]), [[jobs[0]!.id, "a"], [jobs[1]!.id, "b"], [then.id, "last"]].map(([id, name]) => [
    SpanKind.PRODUCER,
    { ...operation("create"), "messaging.destination.name": queue, "messaging.message.id": id, "systole.job.name": name },
  ]));
  assert.deepEqual([send!.kind, send!.attributes], [SpanKind.CLIENT, { ...operation("send"), "messaging.destination.name": queue, "messaging.batch.message_count": 4 }]);
  assert.deepEqual(send!.links.map((link) => link.context.spanId), creates.map((span) => span.spanContext().spanId));
  assert.deepEqual([...creates, send!].map(parentOf), Array(4).fill(request));
  const stored = await Promise.all([...jobs, then].map(async ({ id }) => (await client.jobs.get(id))?.traceparent));
  assert.deepEqual(stored, [header(creates[0]), header(creates[1]), GIVEN, header(creates[2])]);

  exporter.reset();
  await client.enqueueMany([{ queue }, { queue: `${queue}-2` }]);
  assert.equal(spans("send")[0]!.attributes["messaging.destination.name"], undefined);
});

test("a traceparent that is given wins, and an unsampled span still passes its own on", real, async (t) => {
  const client = connect();
  const queue = newQueue();
  const { id } = await inSpan("request", () => client.enqueue({ queue, traceparent: GIVEN }));
  await inSpan("request", () => client.enqueueMany([{ queue, traceparent: GIVEN }]));
  assert.deepEqual(spans().map((span) => span.name), ["request", "request"]);
  assert.equal((await client.jobs.get(id))?.traceparent, GIVEN);
  work(t, client, { queues: [queue], handlers: { "": () => {} } });
  await until("both attempts end", () => spans(`process ${queue}`).length === 2);
  for (const span of spans(`process ${queue}`)) assert.deepEqual([span.spanContext().traceId, parentOf(span)], GIVEN.split("-").slice(1, 3));

  const quiet = connect({ provider: new BasicTracerProvider({ sampler: new AlwaysOffSampler() }) });
  exporter.reset();
  const [parent, unsampled] = await app.startActiveSpan("request", async (span) => [span.spanContext(), await quiet.enqueue({ queue: `${queue}-off` })] as const);
  const [, traceId, spanId, flags] = (await client.jobs.get(unsampled.id))!.traceparent!.split("-");
  assert.deepEqual([traceId, flags], [parent.traceId, "00"]);
  assert.notEqual(spanId, parent.spanId);
  let active: string | undefined;
  work(t, quiet, { queues: [`${queue}-off`], handlers: { "": () => void (active = trace.getActiveSpan()?.spanContext().traceId) } });
  await until("the handler ran", () => active !== undefined);
  assert.equal(active, parent.traceId);
  assert.equal(TraceFlags.NONE, 0);
});

test("a failed attempt records its exception, and the next one joins the same trace", real, async (t) => {
  const client = connect();
  const queue = newQueue();
  const { id } = await client.enqueue({ queue, backoff: fast });
  work(t, client, {
    queues: [queue],
    handlers: {
      "": (_, ctx) => {
        if (ctx.attempt === 1) throw new RangeError("too far");
      },
    },
  });
  assert.equal((await finished(client, id)).state, "completed");
  await until("two attempts end", () => outcomes(queue).length === 2);
  const [first, second] = spans(`process ${queue}`);
  assert.deepEqual(outcomes(queue), ["failed", "completed"]);
  assert.deepEqual([first!.attributes["error.type"], first!.status], ["RangeError", { code: SpanStatusCode.ERROR, message: "too far" }]);
  assert.deepEqual(first!.events.map(({ name, attributes }) => [name, attributes?.["exception.type"], attributes?.["exception.message"]]), [["exception", "RangeError", "too far"]]);
  assert.deepEqual([first, second].map((span) => span!.attributes["systole.job.attempt"]), [1, 2]);
  assert.deepEqual([parentOf(first), parentOf(second)], Array(2).fill(spans(`send ${queue}`)[0]!.spanContext().spanId));
  notError(second!);
});

test("a workflow that waits is one trace, and a saved step has one span", real, async (t) => {
  const client = connect();
  const queue = newQueue();
  const { id } = await client.enqueue({ queue });
  let runs = 0;
  work(t, client, {
    queues: [queue],
    handlers: {
      "": async (_, ctx) => {
        runs++;
        await ctx.step("once", () => 1);
        await ctx.sleep("nap", 300);
        await ctx.waitForSignal("go", { timeoutMs: 60_000 });
      },
    },
  });
  await until("it waits for the signal", () => outcomes(queue).includes("waiting"));
  await client.signal(id, "go");
  await finished(client, id);
  await until("the last attempt ends", () => outcomes(queue).length === 3);
  assert.equal(runs, 3);
  assert.deepEqual(outcomes(queue), ["sleeping", "waiting", "completed"]);
  assert.equal(spans("step once").length, 1);
  assert.equal(new Set(spans().map((span) => span.spanContext().traceId)).size, 1);
  assert.equal(new Set(spans(`process ${queue}`).map(parentOf)).size, 1);
  spans().forEach(notError);
});

test("a step that fails is an error, and one that was told to stop is not", real, async (t) => {
  const client = connect();
  const queue = newQueue();
  const { id } = await client.enqueue({ queue });
  let waits = false;
  work(t, client, {
    queues: [queue],
    leaseMs: 1_000,
    handlers: {
      "": async (_, ctx) => {
        await ctx.step("bad", () => Promise.reject(new TypeError("no"))).catch(() => {});
        await ctx.step("cut", async () => {
          waits = true;
          await sleep(60_000, undefined, { signal: ctx.signal });
        });
      },
    },
  });
  await until("the step runs", () => waits);
  await client.jobs.cancel(id);
  await until("the attempt ends", () => outcomes(queue).length === 1);
  const [bad] = spans("step bad");
  assert.deepEqual([bad!.status, bad!.attributes["error.type"], bad!.events.length], [{ code: SpanStatusCode.ERROR, message: "no" }, "TypeError", 1]);
  notError(spans("step cut")[0]!);
  assert.deepEqual(outcomes(queue), ["cancelled"]);
  notError(spans(`process ${queue}`)[0]!);
});

test("a held job, a lost lease and a job that is given back are no errors", real, async (t) => {
  const client = connect();
  const held = newQueue();
  await client.enqueue({ queue: held });
  work(t, client, {
    queues: [held],
    handlers: {
      "": () => {
        throw new OutcomeUnknownError("who knows");
      },
    },
  });
  await until("it is held", () => outcomes(held).length === 1);

  const lost = newQueue();
  const network = new Network();
  network.fault = ({ path }) => (path.endsWith("/heartbeat") ? "lost" : undefined);
  await client.enqueue({ queue: lost });
  work(t, connect({ network }), { queues: [lost], leaseMs: 1_000, handlers: { "": (_, ctx) => sleep(60_000, undefined, { signal: ctx.signal }) } });
  await until("the lease is lost", () => outcomes(lost).length === 1);

  const released = newQueue();
  await client.enqueue({ queue: released });
  const { worker } = work(t, client, { queues: [released], handlers: { "": (_, ctx) => sleep(60_000, undefined, { signal: ctx.signal }) } });
  await until("it runs", () => worker.running === 1);
  await worker.stop({ timeoutMs: 0 });

  const stuck = newQueue();
  await client.enqueue({ queue: stuck });
  const { worker: other } = work(t, client, { queues: [stuck], handlers: { "": () => sleep(10_000, undefined, { ref: false }) } });
  await until("it runs", () => other.running === 1);
  await other.stop({ timeoutMs: 0 });

  assert.deepEqual([held, lost, released, stuck].map(outcomes), [["held"], ["lease_lost"], ["released"], ["lease_lost"]]);
  for (const queue of [held, lost, released, stuck]) notError(spans(`process ${queue}`)[0]!);
});

test("a request that fails is an error on its spans", real, async () => {
  const network = new Network();
  const client = connect({ network, retries: 0 });
  const queue = newQueue();
  await assert.rejects(client.enqueue({ queue, priority: 1_000 }), SystoleError);
  await assert.rejects(client.enqueueMany([{ queue, priority: 1_000 }, { queue }]), SystoleError);
  const seen = spans().map((span) => [span.name, span.attributes["error.type"], span.status.code, span.events.length]);
  assert.deepEqual(seen, [
    [`send ${queue}`, "invalid", SpanStatusCode.ERROR, 1],
    [`create ${queue}`, "invalid", SpanStatusCode.ERROR, 0],
    [`create ${queue}`, "invalid", SpanStatusCode.ERROR, 0],
    [`send ${queue}`, "invalid", SpanStatusCode.ERROR, 1],
  ]);
});

test("nothing private is in a span", real, async (t) => {
  const client = connect();
  const queue = newQueue();
  const job = { queue, payload: "SECRET-payload", uniqueKey: "SECRET-key", group: "SECRET-group", uniqueForMs: 60_000 };
  const { id } = await client.enqueue(job);
  await client.enqueueMany([{ ...job, uniqueKey: "SECRET-key-2" }]);
  work(t, client, { queues: [queue], handlers: { "": async (_, ctx) => (await ctx.step("s", () => "SECRET-step")) + "SECRET-result" } });
  assert.equal((await finished(client, id)).result, "SECRET-stepSECRET-result");
  await until("both attempts end", () => outcomes(queue).length === 2);

  // A validator's message may quote the payload.
  const picky: StandardSchema<string> = { "~standard": { version: 1, vendor: "test", validate: (value) => ({ issues: [{ message: `not ${String(value)}` }] }) } };
  const strict = new Systole({ url: server.url, token: "", jobs: defineJobs({ bad: picky }), tracing: openTelemetry({ tracerProvider: provider }) });
  const bad = await client.enqueue({ queue: `${queue}-bad`, name: "bad", payload: "SECRET-bad" });
  work(t, strict, { queues: [`${queue}-bad`], handlers: { bad: () => {} } });
  assert.match((await finished(client, bad.id)).error ?? "", /not SECRET-bad/);
  await until("it failed", () => outcomes(`${queue}-bad`).length === 1);
  const text = JSON.stringify(spans().map(({ name, attributes, events, status, links }) => ({ name, attributes, events, status, links })));
  assert.ok(text.includes(queue));
  assert.doesNotMatch(text, /SECRET/);
});

/** Runs a job with a step through this provider, and says how often each part ran. */
async function survives(t: TestContext, tracerProvider: TracerProvider): Promise<void> {
  const network = new Network();
  const client = connect({ provider: tracerProvider, network });
  const queue = newQueue();
  const ran = { handler: 0, step: 0 };
  const { errors } = work(t, client, {
    queues: [queue],
    handlers: {
      ok: async (_, ctx) => {
        ran.handler++;
        return ctx.step("s", () => ++ran.step);
      },
      bad: () => {
        throw new JobError("on purpose", { retry: false });
      },
    },
  });
  const one = await client.enqueue({ queue, name: "ok" });
  const [two] = await client.enqueueMany([{ queue, name: "bad" }]);
  assert.deepEqual([(await finished(client, one.id)).result, ran], [1, { handler: 1, step: 1 }]);
  const failed = await finished(client, two!.id);
  assert.deepEqual([failed.state, failed.attempts.length, failed.error?.includes("on purpose")], ["failed", 1, true]);
  assert.deepEqual([errors.length, network.count("/v1/jobs/batch")], [1, 1]);
  assert.equal((await client.jobs.list({ queue })).length, 2);
}

test("a tracer that throws neither fails nor repeats a job", real, async (t) => {
  let complaints = 0;
  diag.setLogger({ error: () => void complaints++, warn() {}, info() {}, debug() {}, verbose() {} }, { suppressOverrideMessage: true });
  t.after(() => diag.disable());
  const broken = (what: string): never => {
    throw new Error(`broken ${what}`);
  };
  const all = new Proxy({}, { get: (_, key) => () => broken(String(key)) });
  await survives(t, { getTracer: () => broken("getTracer") });
  await survives(t, { getTracer: () => ({ startSpan: () => broken("startSpan") }) as unknown as Tracer });
  await survives(t, { getTracer: () => ({ startSpan: () => all }) as unknown as Tracer });
  assert.ok(complaints > 10);
  diag.setLogger({ error: () => broken("logger"), warn() {}, info() {}, debug() {}, verbose() {} }, { suppressOverrideMessage: true });
  await survives(t, { getTracer: () => ({ startSpan: () => all }) as unknown as Tracer });
});

test("a tracer with ids that the server refuses costs no job", real, async (t) => {
  const { traceId, spanId } = { traceId: "4BF92F3577B34DA6A3CE929D0E0E4736", spanId: "00F067AA0BA902B7" };
  const span = new Proxy({}, { get: (_, key) => () => (key === "spanContext" ? { traceId, spanId, traceFlags: 1 } : undefined) });
  await survives(t, { getTracer: () => ({ startSpan: () => span }) as unknown as Tracer });
});

test("an error doesn't tell the unique key or group that somebody asked for", async () => {
  const refuse = async () => new Response("no", { status: 502 });
  for (const fetch of [undefined, refuse as typeof globalThis.fetch]) {
    const client = new Systole({ url: "http://127.0.0.1:1", token: "", retries: 0, fetch });
    for (const asked of [client.jobs.getByKey("q", "SECRET-key"), client.jobs.list({ group: "SECRET-group" })]) {
      await assert.rejects(asked, (error: unknown) => error instanceof SystoleError && error.message.startsWith("GET /v1/jobs: ") && !error.message.includes("SECRET"));
    }
  }
});

test("a handler can pass on its trace context as it is", real, async (t) => {
  const client = new Systole({ url: server.url, token: "" });
  const queue = newQueue();
  work(t, client, { queues: [queue], handlers: { "": async (_, ctx) => (await client.enqueue({ queue: `${queue}-next`, traceparent: ctx.traceparent })).id } });
  for (const traceparent of [null, GIVEN]) {
    const { id } = await client.enqueue({ queue, traceparent });
    assert.equal((await client.jobs.get(String((await finished(client, id)).result)))!.traceparent, traceparent);
  }
});

test("a broken or missing context manager neither fails nor repeats a job", real, async (t) => {
  const manager = new AsyncLocalStorageContextManager();
  t.after(() => {
    context.disable();
    context.setGlobalContextManager(new AsyncLocalStorageContextManager());
  });
  const broken = (): never => {
    throw new Error("broken context");
  };
  context.disable();
  manager.with = broken as typeof manager.with;
  context.setGlobalContextManager(manager);
  await survives(t, provider);
  // This one calls the function first.
  context.disable();
  manager.with = ((_: unknown, fn: () => unknown) => {
    fn();
    return broken();
  }) as typeof manager.with;
  context.setGlobalContextManager(manager);
  await survives(t, provider);
  context.disable();
  exporter.reset();
  await survives(t, provider);
  const attempt = exporter.getFinishedSpans().find((span) => span.attributes["systole.job.outcome"] === "completed");
  assert.equal(parentOf(spans("step s")[0]), attempt!.spanContext().spanId);
});

test("without tracing there are no spans and no traceparent", real, async (t) => {
  const network = new Network();
  const client = new Systole({ url: server.url, token: "", fetch: network.fetch });
  const queue = newQueue();
  const { id } = await inSpan("request", () => client.enqueue({ queue }));
  await inSpan("request", () => client.enqueueMany([{ queue }]));
  let given: unknown;
  work(t, client, { queues: [queue], handlers: { "": (_, ctx) => void (given = ctx.traceparent) } });
  const job = await finished(client, id);
  assert.deepEqual([job.traceparent, given], [null, null]);
  assert.ok(network.sent.every(({ body }) => !body.includes("traceparent")));
  assert.deepEqual(spans().map((span) => span.name), ["request", "request"]);
});

test("a worker's own context doesn't become the parent of a job without a trace", real, async (t) => {
  const plain = new Systole({ url: server.url, token: "" });
  const queue = newQueue();
  await plain.enqueue({ queue });
  await inSpan("start", async () => void work(t, connect(), { queues: [queue], handlers: { "": () => {} } }));
  await until("it ran", () => outcomes(queue).length === 1);
  assert.equal(spans(`process ${queue}`)[0]!.parentSpanContext, undefined);
});
