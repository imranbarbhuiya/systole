import assert from "node:assert/strict";
import { test } from "node:test";
import { SwallowedParkError, isParkSignal } from "../src/index.ts";
import { Network, connect, finished, newQueue, until, work } from "./harness.ts";

const fast = { kind: "fixed", baseMs: 1 } as const;

test("a saved step does not run again", async (t) => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  let lose = true;
  network.fault = ({ path }) => {
    if (!path.includes("/steps/") || !lose) return undefined;
    lose = false;
    return "unanswered"; // The repeat gets the saved result back.
  };
  const { id } = await client.enqueue({ queue, name: "flow", backoff: fast });
  let runs = 0;
  const seen: unknown[] = [];
  work(t, client, {
    queues: [queue],
    handlers: {
      flow: async (_, ctx) => {
        const charge = await ctx.step("charge", () => ({ run: ++runs, at: new Date(0) }));
        const nothing = await ctx.step("nothing", () => undefined);
        seen.push([charge, nothing]);
        if (ctx.attempt < 3) throw new Error("crash");
        return charge.at.length;
      },
    },
  });
  assert.equal((await finished(client, id)).result, 24);
  assert.equal(runs, 1);
  const saved = [{ run: 1, at: "1970-01-01T00:00:00.000Z" }, null];
  assert.deepEqual(seen, [saved, saved, saved]);
});

test("a failed step may be tried again in the same run, but a key names one step", async (t) => {
  const client = connect();
  const queue = newQueue();
  const again = await client.enqueue({ queue, name: "again" });
  const twice = await client.enqueue({ queue, name: "twice" });
  const inside = await client.enqueue({ queue, name: "inside" });
  work(t, client, {
    queues: [queue],
    handlers: {
      again: async (_, ctx) => {
        const fail = () => Promise.reject(new Error("no"));
        return ctx.step("a", fail).catch(() => ctx.step("a", () => "yes"));
      },
      twice: async (_, ctx) => {
        for (const n of [1, 2]) await ctx.step("same", () => n);
      },
      inside: (_, ctx) => ctx.step("outer", () => ctx.sleep("inner", 10)),
    },
  });
  assert.equal((await finished(client, again.id)).result, "yes");
  assert.match((await finished(client, twice.id)).error ?? "", /"same" is used twice/);
  assert.match((await finished(client, inside.id)).error ?? "", /can't park while the step "outer" runs/);
});

test("a sleep holds no slot, uses no attempt and ends once", async (t) => {
  const client = connect();
  const queue = newQueue();
  const { id } = await client.enqueue({ queue, name: "flow", maxAttempts: 1, priority: 1 });
  const other = await client.enqueue({ queue, name: "other" });
  const order: string[] = [];
  work(t, client, {
    queues: [queue],
    concurrency: 1,
    handlers: {
      flow: async (_, ctx) => {
        const start = await ctx.step("start", () => Date.now());
        order.push("flow");
        await ctx.sleep("one", 400);
        await ctx.sleep("two", 200);
        return Date.now() - start;
      },
      other: () => void order.push("other"),
    },
  });
  const job = await finished(client, id);
  assert.equal(job.state, "completed");
  assert.ok(typeof job.result === "number" && job.result >= 595, `slept ${job.result} ms`);
  assert.equal(job.attempt, 1);
  await finished(client, other.id);
  assert.deepEqual(order, ["flow", "other", "flow", "flow"]);
});

test("a signal wakes a waiting job, and one that came first is kept", async (t) => {
  const client = connect();
  const queue = newQueue();
  const { id } = await client.enqueue({ queue, name: "flow" });
  await client.signal(id, "early", { n: 1 });
  await client.signal(id, "early", { n: 2 });
  work(t, client, {
    queues: [queue],
    handlers: {
      flow: async (_, ctx) => [await ctx.waitForSignal("early", { timeoutMs: 60_000 }), await ctx.waitForSignal("late", { timeoutMs: 60_000 })],
    },
  });
  await until("the job waits", async () => (await client.jobs.get(id))?.state === "waiting");
  await client.signal(id, "other"); // Not the one it waits for.
  await client.signal(id, "late");
  assert.deepEqual((await finished(client, id)).result, [{ timedOut: false, payload: { n: 1 } }, { timedOut: false, payload: null }]);
});

test("a signal between the claim and the wait is not lost", async (t) => {
  const client = connect();
  const queue = newQueue();
  const { id } = await client.enqueue({ queue, name: "flow" });
  let runs = 0;
  work(t, client, {
    queues: [queue],
    handlers: {
      flow: async (_, ctx) => {
        if (++runs === 1) await client.signal(ctx.id, "go", "now");
        return (await ctx.waitForSignal("go", { timeoutMs: 60_000 })).payload ?? null;
      },
    },
  });
  assert.equal((await finished(client, id)).result, "now");
  assert.equal(runs, 2);
});

test("a wait that timed out stays timed out", async (t) => {
  const client = connect();
  const queue = newQueue();
  const { id } = await client.enqueue({ queue, name: "flow", backoff: fast });
  const seen: boolean[] = [];
  work(t, client, {
    queues: [queue],
    handlers: {
      flow: async (_, ctx) => {
        const { timedOut } = await ctx.waitForSignal("approve", { timeoutMs: 100 });
        seen.push(timedOut);
        if (ctx.attempt === 1) {
          await client.signal(ctx.id, "approve", "too late");
          throw new Error("crash");
        }
        return timedOut;
      },
    },
  });
  const job = await finished(client, id);
  assert.deepEqual([job.result, seen, job.signals.length], [true, [true, true], 1]);
});

test("parallel sleeps, and a sleep whose answer gets lost", async (t) => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  const both = await client.enqueue({ queue, name: "both" });
  const lossy = await client.enqueue({ queue, name: "lossy" });
  let lose = true;
  network.fault = ({ path }) => {
    if (path !== `/v1/jobs/${lossy.id}/wait` || !lose) return undefined;
    lose = false;
    return "unanswered";
  };
  const { errors } = work(t, client, {
    queues: [queue],
    handlers: {
      both: async (_, ctx) => {
        await Promise.all([ctx.sleep("a", 100), ctx.sleep("b", 50), ctx.sleep("c", 150)]);
        return "slept";
      },
      lossy: async (_, ctx) => {
        await ctx.sleep("a", 400);
        return "slept";
      },
    },
  });
  for (const { id } of [both, lossy]) {
    const job = await finished(client, id);
    assert.deepEqual([job.result, job.attempt], ["slept", 1]);
  }
  assert.deepEqual(errors.filter(({ id }) => id === both.id), []);
});

test("a sleep nobody awaits and nobody answers holds its job for one more lease", async (t) => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  const { id } = await client.enqueue({ queue, name: "job" });
  network.fault = ({ path }) => (path.endsWith("/wait") ? "lost" : undefined);
  const { worker, errors } = work(t, client, { queues: [queue], leaseMs: 1_000, handlers: { job: (_, ctx) => void ctx.sleep("nap", 60_000) } });
  await until("the job runs", () => worker.running === 1);
  await until("the worker lets go", () => worker.running === 0, 3_000);
  assert.deepEqual([errors.length, errors[0]?.id], [1, id]);
});

test("a sleep the server would refuse saves nothing", async (t) => {
  const client = connect();
  const queue = newQueue();
  const { id } = await client.enqueue({ queue, name: "job", maxAttempts: 1 });
  work(t, client, { queues: [queue], handlers: { job: (_, ctx) => ctx.sleep("nap", 1e12) } });
  const job = await finished(client, id);
  assert.deepEqual([job.state, job.steps], ["failed", []]);
  assert.match(job.error ?? "", /from zero to ten years/);
});

test("a handler that swallows parking neither completes nor fails its job", async (t) => {
  const client = connect();
  const queue = newQueue();
  const ids = await client.enqueueMany(["returns", "throws", "forgets"].map((name) => ({ queue, name })));
  let sideEffects = 0;
  const caught: boolean[] = [];
  const { errors } = work(t, client, {
    queues: [queue],
    handlers: {
      returns: async (_, ctx) => {
        try {
          await ctx.sleep("s", 200);
        } catch (error) {
          caught.push(isParkSignal(error) && !(error instanceof Error) && ctx.signal.aborted);
          await ctx.step("after", () => ++sideEffects).catch(() => {});
          return "wrong";
        }
        return "right";
      },
      throws: async (_, ctx) => {
        try {
          await ctx.sleep("s", 200);
        } catch {
          throw new Error("wrong");
        }
        return "right";
      },
      forgets: async (_, ctx) => {
        const before = Date.now();
        const key = await ctx.step("before", () => before);
        void ctx.sleep("s", 200);
        return Date.now() - key < 200 ? "wrong" : "right";
      },
    },
  });
  for (const { id } of ids) {
    const job = await finished(client, id);
    assert.deepEqual([job.name, job.result, job.attempt, job.attempts], [job.name, "right", 1, []]);
  }
  assert.deepEqual([caught, sideEffects], [[true], 0]);
  assert.deepEqual(errors.map(({ error, id }) => [error instanceof SwallowedParkError, id]).sort(), ids.map(({ id }) => [true, id]).sort());
});
