// Held jobs, unique keys, jobs run by hand, jobs that wait for others and redacted ones. The tests that need the
// server program skip without it: a fake would only repeat what this file expects.
import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { after, test, type TestContext } from "node:test";
import {
  JobError,
  LeaseLostError,
  OutcomeUnknownError,
  Systole,
  SystoleError,
  WorkerStoppedError,
  defineJobs,
  payload,
  type JobContext,
  type JobState,
  type PushedJob,
  verifyWebhook,
} from "../src/index.ts";
import { asksToHold } from "../src/errors.ts";
import { Network, newQueue, sleep, testFetch, until, work } from "./harness.ts";
import { Server, binary } from "./server.ts";

const real = { skip: binary === "" ? "needs SYSTOLE_TEST_SERVER, the path of the systole program" : false, timeout: 60_000 };
const server = new Server();
if (!real.skip) await server.start();
after(() => server.remove());

const fast = { kind: "fixed", baseMs: 1 } as const;
const connect = (network?: Network) => new Systole({ url: server.url, token: "", fetch: network?.fetch ?? testFetch });
const code = (expected: string) => (error: unknown) => error instanceof SystoleError && error.code === expected;
const inState = (client: Systole, id: string, state: JobState) => until(`job ${id} is ${state}`, async () => (await client.jobs.get(id))?.state === state);

test("the options of a job reach the server, in a batch and in a schedule too", real, async () => {
  const client = connect();
  const queue = newQueue();
  const first = await client.enqueue({ queue, uniqueKey: "k", delayMs: 60_000, payload: 1, onDuplicate: "replace", onLost: "hold" });
  assert.deepEqual([first.duplicate, first.replaced], [false, false]);
  assert.equal((await client.jobs.get(first.id))?.onLost, "hold");
  assert.deepEqual(await client.enqueue({ queue, uniqueKey: "k", payload: 2, onDuplicate: "keep" }), { id: first.id, duplicate: true, replaced: false });
  const [again, other] = await client.enqueueMany([
    { queue, uniqueKey: "k", delayMs: 60_000, payload: 3, onDuplicate: "replace" },
    { queue, after: { jobs: [first.id], when: "finished" } },
  ]);
  assert.deepEqual(again, { id: first.id, duplicate: true, replaced: true });
  const job = await client.jobs.get(first.id);
  assert.deepEqual([job?.payload, job?.onLost, job?.after], [3, "retry", null]);
  const blocked = await client.jobs.get(other!.id);
  assert.deepEqual([blocked?.state, blocked?.after], ["blocked", [{ id: first.id, state: "scheduled", waiting: true }]]);
  assert.deepEqual((await client.jobs.list({ queue, state: "blocked" })).map(({ id, onLost }) => [id, onLost]), [[other!.id, "retry"]]);
  assert.equal((await client.queues.get(queue)).counts.blocked, 1);

  const name = newQueue();
  await client.schedules.put(name, { everyMs: 3_600_000, job: { queue: name, onLost: "hold", uniqueKey: "k", onDuplicate: "replace" } });
  await client.schedules.run(name);
  assert.equal((await client.jobs.getByKey(name, "k"))?.onLost, "hold");
  // @ts-expect-error A schedule's job can't wait for others.
  await assert.rejects(client.schedules.put(name, { everyMs: 3_600_000, job: { queue: name, after: { jobs: ["1"] } } }), code("invalid"));
  await client.schedules.delete(name);
});

test("a job is found, run and cancelled by its key", real, async () => {
  const client = connect();
  const queue = `${newQueue()} & é`;
  const uniqueKey = "a/b?c=d&é";
  assert.equal(await client.jobs.getByKey(queue, uniqueKey), null);
  const { id } = await client.enqueue({ queue, uniqueKey, delayMs: 60_000 });
  assert.deepEqual(await client.jobs.getByKey(queue, uniqueKey).then((job) => [job?.id, job?.state]), [id, "scheduled"]);
  assert.equal(await client.jobs.runByKey(queue, uniqueKey), "ready");
  assert.equal(await client.jobs.cancelByKey(queue, uniqueKey), "cancelled");
  assert.equal(await client.jobs.getByKey(queue, uniqueKey), null);
  await assert.rejects(client.jobs.cancelByKey(queue, uniqueKey), code("not_found"));
  await assert.rejects(client.jobs.runByKey(queue, uniqueKey), code("not_found"));

  for (const dots of [".", ".."]) {
    const { id } = await client.enqueue({ queue, uniqueKey: dots, delayMs: 60_000 });
    assert.equal((await client.jobs.getByKey(queue, dots))?.id, id);
    assert.deepEqual([await client.jobs.runByKey(queue, dots), await client.jobs.cancelByKey(queue, dots)], ["ready", "cancelled"]);
  }

  const later = await client.enqueue({ queue, delayMs: 60_000 });
  assert.equal(await client.jobs.run(later.id), "ready");
  await client.jobs.cancel(later.id);
  await assert.rejects(client.jobs.run(later.id), code("conflict"));
  await assert.rejects(client.jobs.settle(later.id, 1), code("conflict"));
});

test("a lost answer to run, settle or a call by key is not repeated", real, async () => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  const { id } = await client.enqueue({ queue, uniqueKey: "k", delayMs: 60_000 });
  network.fault = () => "unanswered";
  for (const call of [
    () => client.jobs.run(id),
    () => client.jobs.runByKey(queue, "k"),
    () => client.jobs.settle(id),
    () => client.jobs.cancelByKey(queue, "k"),
  ]) {
    network.sent.length = 0;
    await assert.rejects(call(), (error) => code("network")(error) && (error as SystoleError).outcomeUnknown);
    assert.equal(network.sent.length, 1);
  }
  assert.equal((await connect().jobs.get(id))?.state, "cancelled");
});

test("a job runs after a batch, and its handler sees how that ended", real, async (t) => {
  const jobs = defineJobs({ part: payload<number>(), report: payload<{ parts: number }>() });
  const client = new Systole({ url: server.url, token: "", jobs, fetch: testFetch });
  const queue = newQueue();
  const parts = [1, 2, 3].map((n) => ({ queue, name: "part" as const, payload: n, maxAttempts: 1 }));
  const added = await client.enqueueManyThen(parts, { queue, name: "report", payload: { parts: 3 } }, { when: "finished" });
  assert.deepEqual([added.jobs.length, added.then.duplicate, added.then.replaced], [3, false, false]);
  const strict = await client.enqueueManyThen([{ queue, name: "part", payload: 2, maxAttempts: 1 }], { queue, name: "report", payload: { parts: 1 } });
  const seen: unknown[] = [];
  work(t, client, {
    queues: [queue],
    handlers: {
      part: (n, ctx) => {
        assert.equal(ctx.after, null);
        if (n === 2) throw new JobError("no", { retry: false });
      },
      report: (_, ctx) => void seen.push(ctx.after),
    },
  });
  await until("the report ran", async () => (await client.jobs.get(added.then.id))?.state === "completed");
  assert.deepEqual(seen, [added.jobs.map(({ id }, i) => ({ id, state: i === 1 ? "failed" : "completed", waiting: false }))]);
  // By default, a failed job holds up the last one, since a retry can still complete it.
  await until("the part fails", async () => (await client.jobs.get(strict.jobs[0]!.id))?.state === "failed");
  const waits = await client.jobs.get(strict.then.id);
  assert.deepEqual([waits?.state, waits?.after], ["blocked", [{ id: strict.jobs[0]!.id, state: "failed", waiting: true }]]);

  const alone = await client.enqueueManyThen([], { queue, name: "report", payload: { parts: 0 } });
  assert.deepEqual([alone.jobs, (await client.jobs.get(alone.then.id))?.after], [[], null]);
  // @ts-expect-error The last job's payload is checked as well.
  void (() => client.enqueueManyThen(parts, { queue, name: "report", payload: 3 }));
});

test("a batch with a job after it is repeated only if every job has a key", real, async () => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  const batch = [{ queue, uniqueKey: "a" }, { queue, uniqueKey: "b" }];
  network.fault = () => (network.sent.length === 1 ? "unanswered" : undefined);
  await assert.rejects(client.enqueueManyThen(batch, { queue }), (error) => (error as SystoleError).outcomeUnknown);
  assert.equal(network.sent.length, 1);
  await client.jobs.cancelByKey(queue, "a");
  await client.jobs.cancelByKey(queue, "b");

  network.sent.length = 0;
  const added = await client.enqueueManyThen(batch, { queue, uniqueKey: "last" });
  assert.equal(network.sent.length, 2);
  assert.deepEqual([...added.jobs, added.then].map((job) => job.duplicate), [true, true, true]);
  assert.deepEqual((await client.jobs.get(added.then.id))?.after?.map((job) => job.id), added.jobs.map((job) => job.id));
});

test("a job that too many wait for fails only the enqueue that names it", real, async () => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  const { id } = await client.enqueue({ queue });
  await client.enqueueMany(Array.from({ length: 1_000 }, () => ({ queue, after: { jobs: [id] } })));
  network.sent.length = 0;
  const answers = await Promise.allSettled([client.enqueue({ queue }), client.enqueue({ queue, after: { jobs: [id] } }), client.enqueue({ queue })]);
  assert.equal(network.sent[0]?.path, "/v1/jobs/batch");
  assert.deepEqual(answers.map(({ status }) => status), ["fulfilled", "rejected", "fulfilled"]);
  assert.ok(code("conflict")((answers[1] as PromiseRejectedResult).reason));
});

test("a handler that doesn't know whether its work happened holds the job", real, async (t) => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  const names = ["plain", "wrapped", "gathered", "step", "busy"];
  const added = await client.enqueueMany(names.map((name) => ({ queue, name, backoff: fast })));
  const decided = await client.enqueue({ queue, name: "decided" });
  let runs = 0;
  let stopTicking = () => {};
  t.after(() => stopTicking());
  // The first answer is lost, so this also checks that the repeat is harmless.
  let lose = true;
  network.fault = ({ path }) => {
    if (!path.endsWith("/fail") || !lose) return undefined;
    lose = false;
    return "unanswered";
  };
  const unknown = () => new OutcomeUnknownError("the bank did not answer");
  const { errors, worker } = work(t, client, {
    queues: [queue],
    leaseMs: 1_000,
    handlers: {
      plain: () => {
        runs++;
        throw unknown();
      },
      wrapped: () => {
        runs++;
        throw new Error("paying failed", { cause: unknown() });
      },
      gathered: async () => {
        runs++;
        await Promise.any([Promise.reject(new Error("no")), Promise.reject(unknown())]);
      },
      step: async (_, ctx) => {
        runs++;
        await ctx.step("pay", () => Promise.reject(unknown()));
      },
      // What it leaves behind keeps using the lease, and any use would make the held job active again.
      busy: async (_, ctx) => {
        runs++;
        const timer = setInterval(() => void ctx.progress(50).catch(() => {}), 1);
        stopTicking = () => clearInterval(timer);
        const left = ctx.step("left behind", () => sleep(60)).catch(() => {});
        void left;
        await sleep(50);
        throw unknown();
      },
      decided: () => {
        throw new JobError("the bank said no", { retry: false, cause: unknown() });
      },
    },
  });
  for (const { id } of added) await inState(client, id, "held");
  await inState(client, decided.id, "failed");
  await until("the worker is done", () => worker.running === 0);
  await sleep(2_500); // Longer than the lease and the server's next look at it.
  for (const { id } of added) {
    const job = await client.jobs.get(id);
    assert.deepEqual([job?.state, job?.onLost, job?.attempts.length], ["held", "retry", 1], job?.name);
    assert.match(job?.error ?? "", /the bank did not answer|paying failed|All promises were rejected/);
  }
  assert.equal(runs, 5);
  assert.equal((await client.queues.get(queue)).counts.held, 5);
  assert.equal(errors.length, 6);

  assert.equal(await client.jobs.settle(added[0]!.id, { receipt: 7 }), "completed");
  assert.deepEqual((await client.jobs.get(added[0]!.id))?.result, { receipt: 7 });
  assert.equal(await client.jobs.settle(added[1]!.id), "completed");
  assert.equal(await client.jobs.cancel(added[2]!.id), "cancelled");
});

test("not knowing still holds the job when only our own clock says that the lease is over", real, async (t) => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  const { id } = await client.enqueue({ queue, name: "job", backoff: fast });
  network.fault = ({ path }) => (path.endsWith("/heartbeat") ? "unanswered" : undefined); // The server does extend the lease.
  let runs = 0;
  work(t, client, {
    queues: [queue],
    leaseMs: 1_000,
    handlers: {
      job: async (_, ctx) => {
        runs++;
        await new Promise((resolve) => ctx.signal.addEventListener("abort", resolve));
        throw new OutcomeUnknownError("cut off", { cause: ctx.signal.reason });
      },
    },
  });
  await inState(client, id, "held");
  await sleep(1_500);
  assert.deepEqual([(await client.jobs.get(id))?.state, runs], ["held", 1]);
});

test("what asks to hold a job", () => {
  const unknown = new OutcomeUnknownError("no answer");
  assert.ok(asksToHold(new AggregateError([1, new Error("a", { cause: new AggregateError([unknown]) })])));
  assert.ok(!asksToHold(new AggregateError([new JobError("the bank said no", { cause: unknown })])));
  const circle = new AggregateError([]);
  circle.errors.push(new Error("a", { cause: circle }), circle);
  assert.ok(!asksToHold(circle));
});

test("a refused repeat of a hold means that the first one worked", real, async (t) => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  const { id } = await client.enqueue({ queue, name: "job" });
  let holds = 0;
  network.fault = ({ path }) => {
    if (!path.endsWith("/fail")) return undefined;
    return ++holds === 1 ? "unanswered" : undefined;
  };
  let answer = "";
  network.answer = ({ path }, text) => (path.endsWith("/fail") ? (answer = text) : text);
  const { worker, errors } = work(t, client, {
    queues: [queue],
    handlers: {
      job: () => {
        throw new OutcomeUnknownError("no answer");
      },
    },
  });
  await inState(client, id, "held");
  await until("the worker is done", () => holds === 2 && worker.running === 0);
  assert.match(answer, /lease_lost/);
  assert.equal((await client.jobs.get(id))?.state, "held");
  assert.deepEqual(errors.map(({ error }) => (error as Error).name), ["OutcomeUnknownError"]);
});

test("a hold waits for everything else that uses the lease", real, async (t) => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  const beats = await client.enqueue({ queue, name: "beats" });
  const saves = await client.enqueue({ queue, name: "saves" });
  const out: Record<string, number> = { [beats.id]: 0, [saves.id]: 0 };
  const outAtHold: Record<string, number | undefined> = {};
  let beating = () => {};
  const beat = new Promise<void>((resolve) => (beating = resolve));
  const about = (path: string) => path.split("/")[3]!;
  network.fault = ({ path }) => {
    if (path.endsWith("/fail")) outAtHold[about(path)] = out[about(path)];
    if (!/heartbeat|steps/.test(path)) return undefined;
    out[about(path)]!++;
    if (path.startsWith(`/v1/jobs/${beats.id}/`)) beating();
    return { late: sleep(150) };
  };
  network.answer = ({ path }, text) => {
    if (/heartbeat|steps/.test(path)) out[about(path)]!--;
    return text;
  };
  const { worker } = work(t, client, {
    queues: [queue],
    leaseMs: 1_000,
    handlers: {
      beats: async () => {
        await beat;
        throw new OutcomeUnknownError("no answer");
      },
      saves: async (_, ctx) => {
        void ctx.step("left behind", () => "done");
        await until("the step is on its way", () => network.count("/steps/") === 1);
        throw new OutcomeUnknownError("no answer");
      },
    },
  });
  for (const { id } of [beats, saves]) await inState(client, id, "held");
  await until("the worker is done", () => worker.running === 0);
  assert.deepEqual(outAtHold, { [beats.id]: 0, [saves.id]: 0 });
  assert.deepEqual((await client.jobs.get(saves.id))?.steps.map(({ result }) => result), ["done"]);
});

test("a hold that is on its way when the lease ends still arrives", real, async (t) => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  const { id } = await client.enqueue({ queue, name: "job", backoff: fast });
  let over = () => {};
  const leaseOver = new Promise<void>((resolve) => (over = resolve));
  network.fault = ({ path }) => {
    if (path.endsWith("/heartbeat")) return "unanswered"; // The server does extend the lease.
    return path.endsWith("/fail") ? { late: leaseOver.then(() => sleep(20)) } : undefined;
  };
  const { worker, errors } = work(t, client, {
    queues: [queue],
    leaseMs: 1_000,
    handlers: {
      job: async (_, ctx) => {
        ctx.signal.addEventListener("abort", over);
        await sleep(750);
        assert.ok(!ctx.signal.aborted);
        throw new OutcomeUnknownError("no answer");
      },
    },
  });
  await inState(client, id, "held");
  await until("the worker is done", () => worker.running === 0);
  assert.match((await client.jobs.get(id))?.error ?? "", /no answer/);
  assert.deepEqual(errors.map(({ error }) => (error as Error).name), ["OutcomeUnknownError"]);
});

test("a handler that doesn't know is heard even if its job is gone", real, async (t) => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  const names = ["cancelled", "lost", "quiet"];
  const added = await client.enqueueMany(names.map((name) => ({ queue, name })));
  const cutOff = async (_: unknown, ctx: JobContext) => {
    await new Promise((resolve) => ctx.signal.addEventListener("abort", resolve));
    throw ctx.name === "quiet" ? new Error("aborted") : new OutcomeUnknownError("no answer", { cause: ctx.signal.reason });
  };
  network.fault = ({ path }) =>
    path.endsWith(`/${added[1]!.id}/heartbeat`) ? Response.json({ error: { code: "lease_lost", message: "over" } }, { status: 409 }) : undefined;
  const { worker, errors } = work(t, client, { queues: [queue], leaseMs: 1_000, handlers: { cancelled: cutOff, lost: cutOff, quiet: cutOff } });
  await until("all run", () => worker.running === 3);
  await client.jobs.cancel(added[0]!.id);
  await client.jobs.cancel(added[2]!.id);
  await until("the worker is done", () => added.every(({ id }) => network.count(`/${id}/heartbeat`) > 0) && errors.length >= 3);
  const heard = (id: string) => errors.filter((report) => report.id === id).map(({ error }) => (error as Error).name);
  assert.deepEqual(added.map(({ id }) => heard(id)), [["OutcomeUnknownError"], ["OutcomeUnknownError", "LeaseLostError"], []]);
});

/** A blocked process reads the answer to its first claim only after the lease. */
function blockFirstClaim(network: Network): void {
  let blocks = true;
  network.answer = ({ path }, text) => {
    if (path === "/v1/claim" && blocks) for (const end = Date.now() + 1_100; Date.now() < end; );
    if (path === "/v1/claim") blocks = false;
    return text;
  };
}

test("a handler doesn't start before its lease is sure", real, async (t) => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  const pay = await client.enqueue({ queue, name: "pay", onLost: "hold" });
  const plain = await client.enqueue({ queue, name: "plain", backoff: fast });
  const seen: unknown[] = [];
  blockFirstClaim(network);
  const handler = (_: unknown, ctx: JobContext) => void seen.push([ctx.name, ctx.attempt, network.count(`/${ctx.id}/heartbeat`) > 0]);
  const { errors } = work(t, client, { queues: [queue], leaseMs: 1_000, handlers: { pay: handler, plain: handler } });
  await inState(client, pay.id, "completed");
  await inState(client, plain.id, "completed");
  assert.deepEqual(seen.sort(), [["pay", 1, true], ["plain", 2, false]]);
  assert.deepEqual(errors.map(({ error, id }) => [(error as Error).name, id]), [["LeaseLostError", plain.id]]);
});

test("stop puts back a job whose handler didn't start yet, whatever its onLost is", real, async (t) => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  const { id } = await client.enqueue({ queue, name: "pay", onLost: "hold" });
  blockFirstClaim(network);
  network.fault = ({ path }) => (path.endsWith("/heartbeat") ? "lost" : undefined);
  let runs = 0;
  const { worker } = work(t, client, { queues: [queue], leaseMs: 1_000, handlers: { pay: () => void runs++ } });
  await until("it asks for the lease", () => network.count("/heartbeat") > 0);
  await worker.stop({ timeoutMs: 0 });
  await inState(client, id, "ready");
  assert.deepEqual([(await client.jobs.get(id))?.attempt, runs], [0, 0]);
});

test("stop holds a job whose handler says that it doesn't know", real, async (t) => {
  const client = connect();
  const queue = newQueue();
  const { id } = await client.enqueue({ queue, name: "job" });
  const { worker } = work(t, client, {
    queues: [queue],
    handlers: {
      job: async (_, ctx) => {
        await new Promise((resolve) => ctx.signal.addEventListener("abort", resolve));
        throw new OutcomeUnknownError("cut off", { cause: ctx.signal.reason });
      },
    },
  });
  await until("the job runs", () => worker.running === 1);
  await worker.stop({ timeoutMs: 0 });
  assert.equal((await client.jobs.get(id))?.state, "held");
});

/** Runs a `pay` and a `plain` job, and cuts the network while both run. */
async function cutOff(t: TestContext, handler: (ctx: JobContext, name: string) => Promise<unknown>) {
  const network = new Network();
  const client = connect(network);
  const direct = connect();
  const queue = newQueue();
  const pay = await client.enqueue({ queue, name: "pay", onLost: "hold" });
  const plain = await client.enqueue({ queue, name: "plain", maxAttempts: 1 });
  const { worker, errors } = work(t, client, {
    queues: [queue],
    leaseMs: 1_000,
    handlers: { pay: (_, ctx) => handler(ctx, "pay"), plain: (_, ctx) => handler(ctx, "plain") },
  });
  await until("both run", () => worker.running === 2);
  network.fault = () => "lost";
  await inState(direct, pay.id, "held");
  await inState(direct, plain.id, "failed");
  return { network, direct, worker, errors, pay: pay.id, plain: plain.id };
}

test("a network break stops an ordinary job, but one that is held goes on", real, async (t) => {
  let finish = () => {};
  const over = new Promise<void>((resolve) => (finish = resolve));
  const reasons: Record<string, unknown> = {};
  const said: Record<string, unknown> = {};
  let steps = 0;
  let undisturbed = false;
  const { network, direct, worker, errors, pay, plain } = await cutOff(t, async (ctx, name) => {
    said[name] = ctx.onLost;
    ctx.signal.addEventListener("abort", () => (reasons[name] = ctx.signal.reason));
    await over;
    await ctx.step("charge", () => ++steps);
    undisturbed = !ctx.signal.aborted;
    return "paid";
  });
  await until("the ordinary one stops", () => reasons["plain"] !== undefined);
  assert.ok(reasons["plain"] instanceof LeaseLostError);
  assert.deepEqual(said, { pay: "hold", plain: "retry" });
  finish();
  await sleep(400);
  assert.equal(steps, 0, "a step started on a lease that nobody confirmed");
  assert.equal(reasons["pay"], undefined);
  network.fault = () => undefined;
  await inState(direct, pay, "completed");
  const job = await direct.jobs.get(pay);
  assert.deepEqual([job?.result, job?.attempt, job?.attempts, steps], ["paid", 1, [], 1]);
  assert.ok(undisturbed);
  await until("the worker is done", () => worker.running === 0);
  assert.equal((await direct.jobs.get(plain))?.state, "failed");
  assert.deepEqual(errors.filter(({ id }) => id === pay), []);
});

test("a finished result of a held job is sent until the network is back", real, async (t) => {
  let finish = () => {};
  const over = new Promise<void>((resolve) => (finish = resolve));
  const { network, direct, pay } = await cutOff(t, async () => {
    await over;
    return "paid";
  });
  finish();
  await until("some tries fail", () => network.count(`/v1/jobs/${pay}/complete`) >= 2);
  assert.equal((await direct.jobs.get(pay))?.state, "held");
  network.fault = () => undefined;
  await inState(direct, pay, "completed");
  assert.deepEqual([(await direct.jobs.get(pay))?.result, (await direct.jobs.get(pay))?.attempts], ["paid", []]);
});

test("a job that is held because its lease ran out still gets the handler's own words", real, async (t) => {
  let finish = () => {};
  const over = new Promise<void>((resolve) => (finish = resolve));
  const { network, direct, worker, pay } = await cutOff(t, async () => {
    await over;
    throw new OutcomeUnknownError("the bank did not answer");
  });
  assert.match((await direct.jobs.get(pay))?.error ?? "", /lease expired/);
  finish();
  await until("some tries fail", () => network.count(`/v1/jobs/${pay}/fail`) >= 2);
  network.fault = () => undefined;
  await until("the worker is done", () => worker.running === 0);
  const job = await direct.jobs.get(pay);
  assert.equal(job?.state, "held");
  assert.match(job?.error ?? "", /the bank did not answer/);
});

test("a held job that a person settled stops its handler when the network is back", real, async (t) => {
  const reasons: unknown[] = [];
  const { network, direct, worker, pay } = await cutOff(t, async (ctx, name) => {
    await new Promise((resolve) => ctx.signal.addEventListener("abort", resolve));
    if (name === "pay") reasons.push(ctx.signal.reason);
    return "too late";
  });
  await sleep(300);
  assert.equal(reasons.length, 0);
  await direct.jobs.settle(pay, "by hand");
  network.fault = () => undefined;
  await until("the worker lets go", () => worker.running === 0);
  assert.ok(reasons[0] instanceof LeaseLostError);
  assert.equal((await direct.jobs.get(pay))?.result, "by hand");
});

test("a claim that doesn't say what onLost is gets no more time than an ordinary one", real, async (t) => {
  const network = new Network();
  network.answer = ({ path }, text) => (path === "/v1/claim" ? text.replaceAll(/,"on_lost":"[a-z]+"/g, "") : text);
  const client = connect(network);
  const queue = newQueue();
  const { id } = await client.enqueue({ queue, name: "job", onLost: "hold" });
  const reasons: unknown[] = [];
  const { worker } = work(t, client, {
    queues: [queue],
    leaseMs: 1_000,
    handlers: {
      job: async (_, ctx) => {
        await new Promise((resolve) => ctx.signal.addEventListener("abort", resolve));
        reasons.push(ctx.signal.reason);
        throw ctx.signal.reason;
      },
    },
  });
  await until("the job runs", () => worker.running === 1);
  network.fault = () => "lost";
  await until("the handler stops", () => reasons.length > 0, 3_000);
  assert.ok(reasons[0] instanceof LeaseLostError);
  await inState(connect(), id, "held");
});

test("stop holds a cut-off job that must not silently run twice, and puts back others", real, async (t) => {
  const client = connect();
  const queue = newQueue();
  const pay = await client.enqueue({ queue, name: "pay", onLost: "hold" });
  const plain = await client.enqueue({ queue, name: "plain" });
  const handler = async (_: unknown, ctx: JobContext) => {
    await new Promise((_resolve, reject) => ctx.signal.addEventListener("abort", () => reject(ctx.signal.reason)));
  };
  const { worker, errors } = work(t, client, { queues: [queue], handlers: { pay: handler, plain: handler } });
  await until("both run", () => worker.running === 2);
  await worker.stop({ timeoutMs: 0 });
  const [held, back] = await Promise.all([client.jobs.get(pay.id), client.jobs.get(plain.id)]);
  assert.deepEqual([held?.state, held?.attempts.length, back?.attempt], ["held", 1, 0]);
  assert.deepEqual(errors.map(({ error, id }) => [error instanceof WorkerStoppedError, id]), [[true, pay.id]]);
});

test("stop holds such a job whatever its handler throws then, unless that is final", real, async (t) => {
  const client = connect();
  const queue = newQueue();
  const ways: Record<string, (reason: unknown) => unknown> = {
    deep: (reason) => new Error("a", { cause: new Error("b", { cause: reason }) }),
    own: () => new Error("the request was aborted"),
    group: (reason) => new AggregateError([reason]),
    later: () => new JobError("busy", { retryInMs: 1 }),
    value: () => "no error at all",
    final: () => new JobError("the bank said no", { retry: false }),
  };
  const names = Object.keys(ways);
  const added = await client.enqueueMany(names.map((name) => ({ queue, name, onLost: "hold" as const })));
  const plain = await client.enqueue({ queue, name: "own" });
  const handler = async (_: unknown, ctx: JobContext) => {
    await new Promise((resolve) => ctx.signal.addEventListener("abort", resolve));
    throw ways[ctx.name]!(ctx.signal.reason);
  };
  const { worker } = work(t, client, { queues: [queue], handlers: Object.fromEntries(names.map((name) => [name, handler])) });
  await until("all run", () => worker.running === names.length + 1);
  await worker.stop({ timeoutMs: 0 });
  const states = await Promise.all(added.map(async ({ id }) => (await client.jobs.get(id))?.state));
  assert.deepEqual(states, ["held", "held", "held", "held", "held", "failed"]);
  assert.equal((await client.jobs.get(plain.id))?.state, "scheduled");
});

/** What 0.1.0 answers: it has no groups either. */
const oldJob = {
  id: "1", queue: "q", name: "", state: "ready", priority: 0, run_at: 5, attempt: 0, max_attempts: 5, worker: null, lease_until: null,
  backoff: { kind: "exponential", base_ms: 1, max_ms: 2 }, unique_key: null, schedule: null, created_at: 5, started_at: null, finished_at: null,
  progress: 0, error: null,
};
const answering = (body: unknown) => new Systole({ url: "http://127.0.0.1:1", token: "", fetch: async () => Response.json(body) });

const TRACE = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

test("a traceparent goes with a job wherever it goes", real, async (t) => {
  const client = connect();
  const queue = newQueue();
  const other = TRACE.replace(/01$/, "00");
  const first = await client.enqueue({ queue, traceparent: TRACE, uniqueKey: "k", delayMs: 60_000 });
  assert.equal((await client.jobs.get(first.id))?.traceparent, TRACE);
  await client.enqueue({ queue, traceparent: other, uniqueKey: "k", onDuplicate: "replace" });
  assert.equal((await client.jobs.get(first.id))?.traceparent, other);
  const { jobs, then } = await client.enqueueManyThen([{ queue, traceparent: TRACE }, { queue }], { queue, traceparent: other });
  const seen = new Map<string, string | null>();
  work(t, client, { queues: [queue], handlers: { "": (_, ctx) => void seen.set(ctx.id, ctx.traceparent) } });
  await until("all ran", () => seen.size === 4);
  assert.deepEqual([first, ...jobs, then].map(({ id }) => seen.get(id)), [other, TRACE, null, other]);
  assert.deepEqual(new Set((await client.jobs.list({ queue })).map((job) => job.traceparent)), new Set([other, TRACE, null]));
  await assert.rejects(client.enqueue({ queue, traceparent: "nonsense" }), code("invalid"));
  // @ts-expect-error A schedule makes many jobs, so they can't all belong to one trace.
  await assert.rejects(client.schedules.put(queue, { everyMs: 3_600_000, job: { queue, traceparent: TRACE } }), code("invalid"));

  const pushed: PushedJob[] = [];
  const secret = `whsec_${Buffer.from("a very secret key of some length").toString("base64")}`;
  const receiver = createServer(async (request, response) => {
    const chunks: Buffer[] = [];
    for await (const chunk of request) chunks.push(chunk as Buffer);
    pushed.push(await verifyWebhook({ secret, headers: request.headers, body: Buffer.concat(chunks) }));
    response.end();
  });
  receiver.listen(0, "127.0.0.1");
  await once(receiver, "listening");
  t.after(() => receiver.close());
  const push = newQueue();
  await client.queues.update(push, { push: { url: `http://127.0.0.1:${(receiver.address() as AddressInfo).port}/`, secret } });
  await client.enqueueMany([{ queue: push, traceparent: TRACE }, { queue: push }]);
  await until("both are pushed", () => pushed.length === 2);
  assert.deepEqual(new Set(pushed.map((job) => job.traceparent)), new Set([TRACE, null]));
});

test("a redacted job keeps its place but not its content", real, async (t) => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  const { id } = await client.enqueue({ queue, payload: "private", backoff: fast });
  await assert.rejects(client.jobs.redact(id), code("conflict"));
  work(t, client, {
    queues: [queue],
    handlers: {
      "": async (_, ctx) => {
        await ctx.step("s", () => "private");
        if (ctx.attempt === 1) throw new Error("private");
        return "private";
      },
    },
  });
  await inState(client, id, "completed");
  assert.equal((await client.jobs.get(id))?.redacted, false);
  let lost = 1;
  network.fault = () => (lost-- > 0 ? "unanswered" : undefined);
  assert.equal(await client.jobs.redact(id), "completed"); // The first try worked, and the second changes nothing.
  const job = await client.jobs.get(id);
  assert.deepEqual([job?.redacted, job?.state, job?.payload, job?.result, job?.error, job?.steps], [true, "completed", null, null, null, []]);
  assert.deepEqual(job?.attempts.map(({ error }) => error), [""]);
  assert.deepEqual((await client.jobs.list({ queue })).map((one) => one.redacted), [true]);
  await assert.rejects(client.jobs.retry(id), code("conflict"));
  await assert.rejects(client.jobs.redact("999999"), code("not_found"));
});

test("a queue keeps and redacts its jobs as it is told, and a result may be gone at once", real, async (t) => {
  const client = connect();
  const queue = newQueue();
  await client.queues.update(queue, { keepDoneMs: 1_000_000, keepFailedMs: 2_000_000, redactAfterMs: 0 });
  await client.queues.update(queue, { maxActive: 3 }); // What isn't named stays.
  const read = async () => client.queues.get(queue).then((q) => [q.keepDoneMs, q.keepFailedMs, q.redactAfterMs]);
  assert.deepEqual(await read(), [1_000_000, 2_000_000, 0]);
  assert.equal((await client.queues.list()).find(({ name }) => name === queue)?.redactAfterMs, 0);
  const { id } = await client.enqueue({ queue, payload: 1 });
  let ran = 0;
  const { errors } = work(t, client, { queues: [queue], handlers: { "": () => ++ran } });
  await inState(client, id, "completed");
  const job = await client.jobs.get(id);
  assert.deepEqual([job?.result, job?.payload, job?.redacted, ran, errors], [null, null, true, 1, []]);
  await client.queues.update(queue, { keepDoneMs: null, keepFailedMs: null, redactAfterMs: null });
  assert.deepEqual(await read(), [null, null, null]);
});

test("a payload and a result of exactly 1 MiB fit, and one byte more doesn't", real, async (t) => {
  const client = connect();
  const queue = newQueue();
  const text = "x".repeat(1024 * 1024 - 2);
  const jobs = await Promise.all([client.enqueue({ queue, payload: text }), client.enqueue({ queue, payload: text })]);
  await client.enqueueMany([{ queue, payload: text }]);
  await assert.rejects(client.enqueue({ queue, payload: `${text}x` }), SystoleError);
  work(t, client, { queues: [queue], handlers: { "": (payload, ctx) => ctx.step("s", () => payload as string) } });
  for (const { id } of jobs) {
    await inState(client, id, "completed");
    assert.equal((await client.jobs.get(id))?.result, text);
  }
});

test("a state from a newer server doesn't make a list unreadable", async () => {
  const client = answering({ jobs: [{ ...oldJob, id: "2", state: "paused", on_lost: "ask" }, oldJob] });
  assert.deepEqual((await client.jobs.list()).map(({ id, state, onLost }) => [id, state, onLost]), [["2", "unknown", "unknown"], ["1", "ready", null]]);
  assert.equal(await answering({ state: "paused" }).jobs.cancel("1"), "unknown");
  const detail = { ...oldJob, payload: 1, result: null, attempts: [], steps: [], signals: [], after: [{ id: "3", state: "paused", waiting: true }, { id: "4", state: null, waiting: false }] };
  assert.deepEqual((await answering(detail).jobs.get("1"))?.after, [{ id: "3", state: "unknown", waiting: true }, { id: "4", state: null, waiting: false }]);
  await assert.rejects(answering({ jobs: [{ ...oldJob, state: 7 }] }).jobs.list(), code("unexpected_response"));
  // @ts-expect-error No server knows this state, so it can't be a filter.
  void (() => client.jobs.list({ state: "unknown" }));
});

test("answers of servers before 0.3 read as nothing held or blocked", async () => {
  assert.deepEqual(await answering({ id: "1", duplicate: false }).enqueue({ queue: "q" }), { id: "1", duplicate: false, replaced: false });
  const detail = await answering({ ...oldJob, payload: 1, result: null, attempts: [], steps: [], signals: [] }).jobs.get("1");
  assert.deepEqual([detail?.onLost, detail?.after, detail?.group], [null, null, null]);
  const counts = { ready: 1, active: 0, waiting: 0, completed: 0, failed: 0, cancelled: 0 };
  const queue = await answering({ name: "q", paused: false, max_active: 0, rate_limit: null, push: null, counts }).queues.get("q");
  assert.deepEqual(queue.counts, { ...counts, held: 0, blocked: 0 });
});

const older = (process.env["SYSTOLE_TEST_OLD_SERVERS"] ?? "").split(",").filter((path) => path !== "");
test("works with older servers", { skip: older.length === 0 ? "needs SYSTOLE_TEST_OLD_SERVERS, paths of older programs with commas between" : false, timeout: 60_000 }, async (t) => {
  for (const path of older) {
    const old = await new Server(path).start();
    t.after(() => old.remove());
    const client = old.client();
    const queue = newQueue();
    const [good, unsure] = await client.enqueueMany([{ queue, name: "good" }, { queue, name: "unsure", backoff: fast }]);
    assert.equal(good?.replaced, false);
    let runs = 0;
    const seen: unknown[] = [];
    work(t, client, {
      queues: [queue],
      handlers: {
        good: (_, ctx) => void seen.push(ctx.after, ctx.onLost),
        unsure: () => {
          runs++;
          throw new OutcomeUnknownError("no answer");
        },
      },
    });
    await inState(client, good!.id, "completed");
    // It can't hold the job, but the job doesn't run again by itself either.
    await inState(client, unsure!.id, "failed");
    const job = await client.jobs.get(unsure!.id);
    assert.match(job?.error ?? "", /no answer[^]*can't hold jobs/);
    assert.deepEqual([runs, seen, job?.onLost, job?.after], [1, [null, null], null, null]);
    assert.deepEqual((await client.jobs.list({ queue })).length, 2);
    const { counts } = await client.queues.get(queue);
    assert.deepEqual([counts.held, counts.blocked], [0, 0]);
    const settings = await client.queues.get(queue);
    assert.deepEqual([settings.keepDoneMs, settings.keepFailedMs, settings.redactAfterMs], [null, null, null]);
    assert.deepEqual([job?.traceparent, job?.redacted], [null, false]);
    await assert.rejects(client.jobs.redact(good!.id), code("not_found"));
    await assert.rejects(client.queues.update(queue, { redactAfterMs: 0 }), code("invalid"));
    await assert.rejects(client.enqueue({ queue, payload: "x".repeat(1024 * 1024) }), (error) => error instanceof SystoleError && error.status === 413);
    for (const extra of [{ traceparent: TRACE }, { onLost: "hold" }, { uniqueKey: "k", onDuplicate: "replace" }, { after: { jobs: [good!.id] } }] as const) {
      await assert.rejects(client.enqueue({ queue, ...extra }), code("invalid"));
    }
    await assert.rejects(client.enqueueManyThen([{ queue }], { queue }), code("invalid"));
  }
});

test("a partial completion refills only its own slot while the other handler is busy", real, async (t) => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  const jobs = await client.enqueueMany(Array.from({ length: 6 }, (_, payload) => ({ queue, name: "run", payload })));
  let release!: () => void;
  const gate = new Promise<void>((resolve) => (release = resolve));
  const seen: unknown[] = [];
  const { worker, errors } = work(t, client, {
    queues: [queue],
    concurrency: 2,
    handlers: {
      run: async (value) => {
        seen.push(value);
        if (value === 0) await gate;
      },
    },
  });
  try {
    await inState(client, jobs[5]!.id, "completed");
    assert.deepEqual(seen, [0, 1, 2, 3, 4, 5]);
    assert.equal(network.count("/v1/claim"), 1);
    for (const { body, path } of network.sent) {
      if (path === "/v1/complete") assert.equal(JSON.parse(body).claim.limit, 1);
    }
  } finally {
    release();
    await worker.stop();
  }
  assert.deepEqual(errors, []);
  assert.equal(worker.running, 0);
});

test("a full worker replaces its jobs without a separate claim and returns a late batch on stop", real, async (t) => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  const jobs = await client.enqueueMany(Array.from({ length: 6 }, (_, payload) => ({ queue, name: "run", payload })));
  let release!: () => void;
  const gate = new Promise<void>((resolve) => (release = resolve));
  let batches = 0;
  network.fault = ({ path, body }) => {
    if (path === "/v1/complete" && JSON.parse(body).claim && ++batches === 2) return gate;
  };
  const seen: unknown[] = [];
  const { worker, errors } = work(t, client, { queues: [queue], concurrency: 2, handlers: { run: (value) => void seen.push(value) } });
  try {
    await inState(client, jobs[5]!.id, "active");
    assert.equal(network.count("/v1/claim"), 1);
  } finally {
    const stopped = worker.stop();
    release();
    await stopped;
  }
  assert.deepEqual(seen, [0, 1, 2, 3]);
  assert.deepEqual(errors, []);
  assert.equal(worker.running, 0);
  for (const { id } of jobs.slice(4)) {
    await inState(client, id, "ready");
    assert.equal((await client.jobs.get(id))?.attempt, 0);
  }
});

test("a lost answer to a completion with a claim repeats only the completion", real, async (t) => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  const jobs = await client.enqueueMany([{ queue, name: "run" }, { queue, name: "run" }]);
  let lost = false;
  network.fault = ({ path }) => {
    if (path === "/v1/complete" && !lost) {
      lost = true;
      return "unanswered";
    }
  };
  const { worker, errors } = work(t, client, { queues: [queue], concurrency: 1, handlers: { run: () => 1 } });
  await until("the result was sent again", () => network.count("/v1/complete") >= 2);
  await worker.stop();
  const requests = network.sent.filter((r) => r.path === "/v1/complete").map((r) => JSON.parse(r.body));
  assert.ok(requests[0].claim);
  assert.deepEqual(requests[1], { jobs: requests[0].jobs });
  assert.equal((await client.jobs.get(jobs[0]!.id))?.result, 1);
  assert.equal((await client.jobs.get(jobs[1]!.id))?.state, "active");
  assert.deepEqual(errors, []);
});

test("an idle worker uses one waiting claim, then finishes its next wait on stop", real, async (t) => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  const { worker, errors } = work(t, client, { queues: [queue], leaseMs: 2000, handlers: { run: () => "ok" } });
  await until("the first wait", () => network.count("/v1/next") === 1);
  const { id } = await client.enqueue({ queue, name: "run" });
  await inState(client, id, "completed");
  await until("another wait", () => network.count("/v1/next") === 2);
  await worker.stop();
  assert.deepEqual(errors, []);
  assert.equal((await client.jobs.get(id))?.result, "ok");
  assert.equal(worker.running, 0);
});

test("a worker without a waiting slot still wakes on ready hints", real, async (t) => {
  for (const [code, status] of [["not_found", 404], ["overloaded", 503]] as const) {
    const network = new Network();
    network.fault = ({ path }) => {
      if (path === "/v1/next") return Response.json({ error: { code, message: code } }, { status });
    };
    const client = connect(network);
    const queue = newQueue();
    const { worker, errors } = work(t, client, { queues: [queue], handlers: { run: () => "ok" } });
    await until("the refused wait", () => network.count("/v1/next") === 1);
    const { id } = await client.enqueue({ queue, name: "run" });
    await inState(client, id, "completed");
    await worker.stop();
    assert.equal(network.count("/v1/next"), 1);
    assert.deepEqual(errors, []);
  }
});

test("stop returns a late waiting claim without starting or spending an attempt", real, async (t) => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  let release!: () => void;
  const gate = new Promise<void>((resolve) => (release = resolve));
  network.fault = ({ path }) => path === "/v1/next" ? gate : undefined;
  let ran = false;
  const { worker, errors } = work(t, client, { queues: [queue], handlers: { run: () => void (ran = true) } });
  await until("open wait", () => network.count("/v1/next") === 1);
  const { id } = await client.enqueue({ queue, name: "run", onLost: "hold" });
  await inState(client, id, "active");
  const stopped = worker.stop({ timeoutMs: 0 });
  setTimeout(release, 1_500); // Later than the grace that running handlers get.
  await stopped;
  assert.equal(ran, false);
  assert.equal(network.count("/wait"), 1);
  await inState(client, id, "ready");
  assert.equal((await client.jobs.get(id))?.attempt, 0);
  assert.deepEqual(errors, []);
});

test("a worker retries temporary wait failures but remembers a missing route", real, async (t) => {
  const now = performance.now.bind(performance);
  let offset = 0;
  t.mock.method(performance, "now", () => now() + offset);
  for (const kind of ["cut", "overloaded", "not_found"] as const) {
    const network = new Network();
    const client = connect(network);
    const queue = newQueue();
    let refused = true;
    network.fault = ({ path }) => {
      if (path !== "/v1/next" || !refused) return;
      if (kind === "cut") return "lost";
      return Response.json({ error: { code: kind, message: kind } }, { status: kind === "overloaded" ? 503 : 404 });
    };
    const { worker, errors } = work(t, client, { queues: [queue], leaseMs: 1000, handlers: { run: () => "ok" } });
    const tries = kind === "cut" ? 2 : 1;
    await until("wait refused", () => network.count("/v1/next") >= tries);
    const run = async () => {
      const { id } = await client.enqueue({ queue, name: "run" });
      await inState(client, id, "completed");
    };
    await run();
    await sleep(400);
    assert.equal(network.count("/v1/next"), tries, kind);
    assert.equal(errors.length, kind === "cut" ? 1 : 0);
    refused = false;
    offset += 90_000;
    await run();
    if (kind !== "not_found") await until("waiting again", () => network.count("/v1/next") > tries);
    await worker.stop();
    if (kind === "not_found") assert.equal(network.count("/v1/next"), 1);
  }
});
