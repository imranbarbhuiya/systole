import assert from "node:assert/strict";
import { test } from "node:test";
import { setTimeout as abortableSleep } from "node:timers/promises";
import { JobCancelledError, JobError, LeaseLostError, Systole, Worker, WorkerStoppedError, defineJobs, payload } from "../src/index.ts";
import { Network, connect, finished, newQueue, sleep, token, until, url, work } from "./harness.ts";

const fast = { kind: "fixed", baseMs: 1 } as const;

test("runs jobs and saves their results", async (t) => {
  const jobs = defineJobs({ add: payload<{ a: number; b: number }>(), stamp: payload<{ at: Date }>() });
  const client = new Systole({ url, token, jobs });
  const queue = newQueue();
  const add = await client.enqueue({ queue, group: "math", name: "add", payload: { a: 1, b: 2 } });
  const stamp = await client.enqueue({ queue, name: "stamp", payload: { at: new Date(0) } });
  const { errors } = work(t, client, {
    queues: [queue],
    handlers: {
      add: ({ a, b }, ctx) => ({ sum: a + b, attempt: ctx.attempt, group: ctx.group }),
      stamp: ({ at }) => void at.toUpperCase(), // A date arrives as a string, and its type says so.
    },
  });
  assert.deepEqual((await finished(client, add.id)).result, { sum: 3, attempt: 1, group: "math" });
  assert.equal((await finished(client, stamp.id)).result, null);
  assert.deepEqual(errors, []);
});

test("never claims more than its free slots", async (t) => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  const ids = await client.enqueueMany(Array.from({ length: 20 }, () => ({ queue, name: "job" })));
  let active = 0;
  let most = 0;
  const limits: string[] = [];
  network.fault = ({ path, body }) => {
    // `worker` exists by now: the first claim leaves after `work` returns.
    if (path === "/v1/claim") limits.push(`${JSON.parse(body).limit <= 3 - active}`);
    return undefined;
  };
  work(t, client, {
    queues: [queue],
    concurrency: 3,
    handlers: {
      job: async () => {
        most = Math.max(most, ++active);
        await sleep(5 + Math.random() * 20);
        active--;
      },
    },
  });
  for (const { id } of ids) assert.equal((await finished(client, id)).state, "completed");
  assert.equal(most, 3);
  assert.ok(limits.length > 1 && !limits.includes("false"), limits.join());
});

test("an idle worker waits for events, and survives a cut stream", async (t) => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  work(t, client, { queues: [queue], handlers: { job: () => "done" } });
  // One claim at the start, and one when the stream opens.
  await until("the stream opens", () => network.count("/v1/claim") === 2);
  await sleep(100);
  const claims = network.count("/v1/claim");
  await sleep(300);
  assert.equal(network.count("/v1/claim"), claims, "claimed without an event");

  const first = await client.enqueue({ queue, name: "job" });
  assert.equal((await finished(client, first.id)).result, "done");

  // This job's event has no stream to arrive on. Opening the next one makes up for it.
  network.cutStreams();
  const second = await client.enqueue({ queue, name: "job" });
  assert.equal((await finished(client, second.id)).result, "done");
  assert.equal(network.count("/v1/events"), 2);
});

test("a refresh hint wakes an idle worker", async (t) => {
  const network = new Network();
  let refresh!: () => void;
  const client = new Systole({
    url, token,
    fetch: async (address, init) => {
      if (!address.includes("/v1/events")) return network.fetch(address, init);
      return new Response(new ReadableStream({
        start(controller) {
          refresh = () => controller.enqueue(new TextEncoder().encode("event: refresh\ndata: {}\n\n"));
          init.signal?.addEventListener("abort", () => controller.close(), { once: true });
        },
      }));
    },
  });
  work(t, client, { queues: [newQueue()], handlers: { job: () => "done" } });
  await until("open", () => network.count("/v1/claim") === 2);
  refresh();
  await until("claim after refresh", () => network.count("/v1/claim") === 3, 1500);
});

test("backs off while the stream keeps failing, and still claims now and then", async (t) => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  network.fault = ({ path }) => (path.startsWith("/v1/events") ? "lost" : undefined);
  const { errors } = work(t, client, { queues: [queue], pollIntervalMs: 200, handlers: { job: () => "done" } });
  await sleep(100);
  const { id } = await client.enqueue({ queue, name: "job" });
  assert.equal((await finished(client, id)).result, "done");
  await sleep(700);
  assert.ok(network.count("/v1/events") >= 2 && network.count("/v1/events") <= 5, `${network.count("/v1/events")} tries`);
  assert.equal(errors.length, 1, "reports an outage once");
});

test("heartbeats keep a job that outlives its lease", async (t) => {
  const client = connect();
  const queue = newQueue();
  const { id } = await client.enqueue({ queue, name: "job" });
  work(t, client, {
    queues: [queue],
    leaseMs: 1_000,
    handlers: {
      job: async (_, ctx) => {
        await ctx.progress(40);
        await abortableSleep(2_300, undefined, { signal: ctx.signal });
      },
    },
  });
  const job = await finished(client, id);
  assert.deepEqual([job.state, job.attempt, job.progress, job.attempts], ["completed", 1, 40, []]);
});

test("cancelling aborts the handler and saves nothing", async (t) => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  const { id } = await client.enqueue({ queue, name: "job" });
  let reason: unknown;
  const { worker, errors } = work(t, client, {
    queues: [queue],
    handlers: {
      job: async (_, ctx) => {
        await new Promise((resolve) => ctx.signal.addEventListener("abort", resolve));
        reason = ctx.signal.reason;
        return "too late";
      },
    },
  });
  await until("the job runs", () => worker.running === 1);
  await client.jobs.cancel(id);
  // The lease is 30 s, so this comes from the event and not from a regular heartbeat.
  await until("the handler stops", () => worker.running === 0, 3_000);
  assert.ok(reason instanceof JobCancelledError);
  assert.deepEqual([(await client.jobs.get(id))?.state, (await client.jobs.get(id))?.result], ["cancelled", null]);
  assert.equal(network.count("complete") + network.count("fail"), 0);
  assert.deepEqual(errors, []);
});

test("a worker that lost its lease stops, and can't overwrite the next one", async (t) => {
  const cutOff = new Network();
  const slow = connect(cutOff);
  const queue = newQueue();
  const { id } = await slow.enqueue({ queue, name: "job", backoff: fast });
  let reason: unknown;
  const first = work(t, slow, {
    queues: [queue],
    leaseMs: 1_000,
    handlers: {
      job: async (_, ctx) => {
        await new Promise((resolve) => ctx.signal.addEventListener("abort", resolve));
        reason = ctx.signal.reason;
        return "stale";
      },
    },
  });
  await until("the job runs", () => first.worker.running === 1);
  cutOff.fault = () => "lost";

  const second = work(t, connect(), { queues: [queue], handlers: { job: () => "fresh" } });
  const job = await finished(connect(), id);
  assert.deepEqual([job.result, job.attempt, job.attempts[0]?.error], ["fresh", 2, "lease expired"]);
  await until("the first worker lets go", () => first.worker.running === 0);
  assert.ok(reason instanceof LeaseLostError);
  assert.ok(first.errors.some(({ error, id: about }) => error === reason && about === id));
  assert.equal(cutOff.count("complete"), 0);
  assert.deepEqual(second.errors, []);
});

test("a failed handler retries, unless its error says not to", async (t) => {
  const client = connect();
  const queue = newQueue();
  const flaky = await client.enqueue({ queue, name: "flaky", backoff: fast });
  const fatal = await client.enqueue({ queue, name: "fatal" });
  const later = await client.enqueue({ queue, name: "later" }); // Its own backoff is 1 s.
  const unknown = await client.enqueue({ queue, name: "unknown", maxAttempts: 1 });
  const cyclic = await client.enqueue({ queue, name: "cyclic" });
  const { errors } = work(t, client, {
    queues: [queue],
    handlers: {
      flaky: (_, ctx) => {
        if (ctx.attempt < 3) throw new Error("not yet");
        return ctx.attempt;
      },
      fatal: () => {
        throw new JobError("never", { retry: false });
      },
      later: (_, ctx) => {
        if (ctx.attempt === 1) throw new JobError("soon", { retryInMs: 1 });
      },
      cyclic: () => {
        const loop: { self?: unknown } = {};
        return (loop.self = loop);
      },
    },
  });
  const job = await finished(client, flaky.id);
  assert.deepEqual([job.result, job.attempts.length], [3, 2]);
  assert.match(job.attempts[0]?.error ?? "", /not yet/);
  assert.deepEqual([(await finished(client, fatal.id)).state, (await finished(client, fatal.id)).attempt], ["failed", 1]);
  const again = await finished(client, later.id);
  assert.ok(again.state === "completed" && again.finishedAt! - again.createdAt < 900);
  assert.match((await finished(client, unknown.id)).error ?? "", /no handler for "unknown"/);
  assert.deepEqual([(await finished(client, cyclic.id)).state, (await finished(client, cyclic.id)).attempt], ["failed", 1]);
  assert.equal(errors.length, 6);
});

test("jobs that finish together complete together", async (t) => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  const ids = await client.enqueueMany(Array.from({ length: 40 }, (_, i) => ({ queue, name: "job", payload: i })));
  work(t, client, { queues: [queue], concurrency: 40, handlers: { job: (n) => n } });
  const results = await Promise.all(ids.map(async ({ id }) => (await finished(client, id)).result));
  assert.deepEqual(results, ids.map((_, i) => i));
  assert.ok(network.count("/v1/complete") <= 4, `${network.count("/v1/complete")} requests`);
});

test("a result the server refuses fails only its own job", async (t) => {
  const client = connect();
  const queue = newQueue();
  const ids = await client.enqueueMany(Array.from({ length: 9 }, (_, i) => ({ queue, name: "job", payload: i })));
  const deep = (levels: number): unknown => (levels === 0 ? 1 : [deep(levels - 1)]);
  const { errors } = work(t, client, { queues: [queue], concurrency: 9, handlers: { job: (n) => (n === 4 ? deep(400) : n) } });
  const jobs = await Promise.all(ids.map(({ id }) => finished(client, id)));
  assert.deepEqual(jobs.map((job) => job.state), ids.map((_, i) => (i === 4 ? "failed" : "completed")));
  assert.deepEqual(jobs.map((job) => job.attempt), ids.map(() => 1));
  assert.match(jobs[4]?.error ?? "", /can't be saved/);
  assert.equal(errors.length, 1);
});

test("a queue with a comma in its name wakes its worker", async (t) => {
  const network = new Network();
  const client = connect(network);
  const queue = `${newQueue()},b`;
  const { worker } = work(t, client, { queues: [queue], handlers: { job: () => "done" } });
  await until("the stream opens", () => network.count("/v1/claim") === 2);
  const { id } = await client.enqueue({ queue, name: "job" });
  const job = await finished(client, id);
  assert.ok(job.finishedAt! - job.createdAt < 5_000, "only the poll found it");
  assert.equal(worker.running, 0);
});

test("a lost answer to a complete is repeated and harmless", async (t) => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  let faults = 1;
  network.fault = ({ path }) => (path === "/v1/complete" && faults-- > 0 ? "unanswered" : undefined);
  const { id } = await client.enqueue({ queue, name: "job" });
  const { worker, errors } = work(t, client, { queues: [queue], handlers: { job: () => 1 } });
  assert.equal((await finished(client, id)).result, 1);
  await until("the worker is done", () => worker.running === 0);
  assert.equal(network.count("/v1/complete"), 2);
  assert.deepEqual(errors, []);
});

test("stop finishes what runs and claims nothing more", async (t) => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  const { id } = await client.enqueue({ queue, name: "job" });
  const { worker } = work(t, client, { queues: [queue], handlers: { job: () => sleep(300, "done") } });
  await until("the job runs", () => worker.running === 1);
  const stopped = worker.stop();
  const claims = network.count("/v1/claim");
  const next = await client.enqueue({ queue, name: "job" });
  await stopped;
  assert.equal((await client.jobs.get(id))?.result, "done");
  assert.equal((await client.jobs.get(next.id))?.state, "ready");
  assert.equal(network.count("/v1/claim"), claims);
  assert.throws(() => worker.start(), /can't start again/);
});

test("stop aborts late handlers and puts their jobs back", async (t) => {
  const client = connect();
  const queue = newQueue();
  const polite = await client.enqueue({ queue, name: "polite", maxAttempts: 1 });
  const deaf = await client.enqueue({ queue, name: "deaf" });
  let reason: unknown;
  const { worker, errors } = work(t, client, {
    queues: [queue],
    leaseMs: 5_000,
    handlers: {
      polite: async (_, ctx) => {
        ctx.signal.addEventListener("abort", () => (reason = ctx.signal.reason));
        await abortableSleep(20_000, undefined, { signal: ctx.signal });
      },
      deaf: () => sleep(4_000, undefined, { ref: false }),
    },
  });
  await until("both run", () => worker.running === 2);
  const asked = Date.now();
  await worker.stop({ timeoutMs: 100 });
  assert.ok(Date.now() - asked < 2_500, "stop took too long");
  assert.ok(reason instanceof WorkerStoppedError);
  assert.deepEqual(errors.map(({ id }) => id), [deaf.id]);
  // On its last attempt, and still not failed: stopping a worker isn't the job's fault.
  const job = await client.jobs.get(polite.id);
  assert.deepEqual([job?.attempt, job?.attempts, job?.state === "waiting" || job?.state === "ready"], [0, [], true]);
  assert.equal((await client.jobs.get(deaf.id))?.state, "active");
});

test("stop puts back jobs that arrive in a late claim", async () => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  const { id } = await client.enqueue({ queue, name: "job" });
  let answer = () => {};
  network.fault = ({ path }) => (path === "/v1/claim" ? new Promise<void>((resolve) => (answer = resolve)) : undefined);
  let ran = false;
  const worker = new Worker(client, { queues: [queue], handlers: { job: () => void (ran = true) } }).start();
  await until("the claim took the job", async () => (await client.jobs.get(id))?.state === "active");
  const stopped = worker.stop();
  answer();
  await stopped;
  const job = await client.jobs.get(id);
  assert.deepEqual([ran, job?.attempt], [false, 0]);
});
