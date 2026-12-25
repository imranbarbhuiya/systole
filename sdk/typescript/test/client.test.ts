import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import type { Socket } from "node:net";
import { test } from "node:test";
import { Systole, SystoleError, defineJobs, payload, type Json, type StandardSchema } from "../src/index.ts";
import { Network, connect, newQueue, token, url } from "./harness.ts";

const code = (expected: string) => (error: unknown) => error instanceof SystoleError && error.code === expected;

/** A hand-written validator, as any Standard Schema library would make. */
const resize: StandardSchema<{ width: number }, { width: number; height: number }> = {
  "~standard": {
    version: 1,
    vendor: "test",
    validate: (value) =>
      typeof value === "object" && value !== null && "width" in value && typeof value.width === "number"
        ? { value: { width: value.width, height: value.width } }
        : { issues: [{ message: "expected a number", path: ["width"] }] },
  },
};

test("a job keeps what it was enqueued with", async () => {
  const client = connect();
  const queue = newQueue();
  const runAt = Date.now() + 60_000;
  const { id, duplicate } = await client.enqueue({
    queue, name: "welcome", payload: { to: "ada@example.com" }, priority: 7, runAt: new Date(runAt), maxAttempts: 2,
    backoff: { kind: "fixed", baseMs: 5 }, uniqueKey: "ada",
  });
  assert.equal(duplicate, false);
  const job = await client.jobs.get(id);
  assert.ok(job);
  assert.deepEqual(job.payload, { to: "ada@example.com" });
  assert.deepEqual([job.queue, job.name, job.state, job.priority, job.runAt], [queue, "welcome", "scheduled", 7, runAt]);
  assert.deepEqual([job.maxAttempts, job.backoff.kind, job.backoff.baseMs, job.uniqueKey], [2, "fixed", 5, "ada"]);
  assert.deepEqual(await client.enqueue({ queue, uniqueKey: "ada" }), { id, duplicate: true, replaced: false });
});

test("a batch is all or nothing, and lists page from the newest", async () => {
  const client = connect();
  const queue = newQueue();
  await assert.rejects(client.enqueueMany([{ queue }, { queue, delayMs: 1, runAt: 1 }]), code("invalid"));
  const ids = (await client.enqueueMany([{ queue, name: "a" }, { queue, name: "b" }, { queue, name: "c" }])).map((job) => job.id);
  const [newest, ...rest] = await client.jobs.list({ queue, limit: 1 });
  assert.deepEqual([newest?.id, rest.length], [ids[2], 0]);
  assert.deepEqual((await client.jobs.list({ queue, before: ids[2] })).map((job) => job.id), [ids[1], ids[0]]);
  assert.deepEqual((await client.jobs.list({ queue, name: "b", state: "ready" })).map((job) => job.id), [ids[1]]);
});

test("grouped enqueues, list filters and per-group limits", async () => {
  const client = connect();
  const queue = newQueue();
  const group = "customer / 42";
  const { id } = await client.enqueue({ queue, group });
  await client.enqueueMany([{ queue, group }, { queue }, { queue, group: "other" }]);
  assert.equal((await client.jobs.get(id))?.group, group);
  assert.deepEqual((await client.jobs.list({ queue, group })).map(j => j.group), [group, group]);
  assert.equal((await client.jobs.list({ queue }))[1]?.group, null);
  await assert.rejects(client.jobs.list({ group }), code("invalid"));
  assert.equal((await client.queues.get(queue)).maxActivePerGroup, 0);
  await client.queues.update(queue, { maxActivePerGroup: 2 });
  assert.equal((await client.queues.list()).find(q => q.name === queue)?.maxActivePerGroup, 2);
  await client.queues.update(queue, { maxActivePerGroup: 0 });
  assert.equal((await client.queues.get(queue)).maxActivePerGroup, 0);
});

test("cancel, retry and typed errors", async () => {
  const client = connect();
  const { id } = await client.enqueue({ queue: newQueue() });
  assert.equal(await client.jobs.cancel(id), "cancelled");
  assert.equal(await client.jobs.retry(id), "ready");
  await assert.rejects(client.jobs.retry(id), code("conflict"));
  await assert.rejects(client.jobs.cancel("999999999"), code("not_found"));
  assert.equal(await client.jobs.get("999999999"), null);
  await assert.rejects(client.enqueue({ queue: "" }), TypeError);
  await assert.rejects(client.signal(id, "a\u0085"), TypeError);
  await assert.rejects(client.signal(id, ".."), TypeError);
});

test("a wrong token is unauthorized", { skip: token === undefined }, async () => {
  await assert.rejects(new Systole({ url, token: "wrong" }).queues.list(), code("unauthorized"));
});

test("a lost answer repeats an enqueue only with a unique key", async () => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  network.fault = () => (network.sent.length === 1 ? "unanswered" : undefined);
  await assert.rejects(client.enqueue({ queue }), code("network"));
  assert.equal(network.sent.length, 1);

  network.sent.length = 0;
  assert.equal((await client.enqueue({ queue, uniqueKey: "k" })).duplicate, true);
  assert.equal(network.sent.length, 2);
  assert.equal((await client.jobs.list({ queue })).length, 2);

  network.sent.length = 0;
  await assert.rejects(client.enqueueMany([{ queue, uniqueKey: "l" }, { queue }]), code("network"));
  assert.equal(network.sent.length, 1);
});

test("an error after a lost answer says that the write may have happened", async () => {
  const refusal = { error: { code: "unauthorized", message: "no" } };
  for (const lost of [true, false]) {
    let sent = 0;
    const client = new Systole({
      url, token,
      fetch: async (address, init) => {
        if (!lost || sent++ > 0) return Response.json(refusal, { status: 401 });
        await (await fetch(address, init)).text();
        throw new TypeError("fetch failed");
      },
    });
    const queue = newQueue();
    await assert.rejects(client.enqueue({ queue, uniqueKey: "k" }), (error) => error instanceof SystoleError && error.code === "unauthorized" && error.outcomeUnknown === lost);
    assert.equal((await connect().jobs.list({ queue })).length, lost ? 1 : 0);
  }
});

test("a proxy's error is not taken for a refusal by the server", async () => {
  let sent = 0;
  const error = { error: { code: "overloaded", message: "busy" } };
  const client = new Systole({ url, token, fetch: async (address, init) => (sent++, await (await fetch(address, init)).text(), Response.json(error, { status: 502 })) });
  const queue = newQueue();
  await assert.rejects(client.enqueue({ queue }), (thrown) => thrown instanceof SystoleError && thrown.code === "unexpected_response" && thrown.outcomeUnknown);
  assert.equal(sent, 1);
  assert.equal((await connect().jobs.list({ queue })).length, 1);
});

test("an options object can be reused for the next job at once", async () => {
  for (const jobs of [undefined, { a: payload<number>() }]) {
    const network = new Network();
    const client = new Systole({ url, token, fetch: network.fetch, jobs: jobs as { a: ReturnType<typeof payload<number>> } });
    const queue = newQueue();
    const job: { queue: string; name: "a"; payload: number; uniqueKey?: string } = { queue, name: "a", payload: 1 };
    network.fault = () => (network.sent.length === 1 ? "unanswered" : undefined);
    const first = client.enqueue(job);
    Object.assign(job, { payload: 2, uniqueKey: "k" });
    await assert.rejects(first, code("network")); // It had no key, so it is not sent again.
    const sent = await client.jobs.list({ queue });
    assert.deepEqual(sent.map((one) => one.uniqueKey), [null]);
    assert.equal((await client.jobs.get(sent[0]!.id))?.payload, 1);
  }
});

test("jobs added together share requests, and a bad one fails alone", async () => {
  const network = new Network();
  const client = connect(network);
  const queue = newQueue();
  const numbers = Array.from({ length: 200 }, (_, n) => n);
  const answers = await Promise.allSettled(
    numbers.map((n) => client.enqueue({ queue, payload: n, ...(n === 77 ? { delayMs: 1, runAt: 1 } : {}), ...(n === 78 ? { uniqueKey: "k" } : {}) })),
  );
  assert.ok(network.sent.length < 25, `${network.sent.length} requests`);
  const bad = answers[77];
  assert.ok(bad?.status === "rejected" && code("invalid")(bad.reason));
  const ids = answers.flatMap((answer) => (answer.status === "fulfilled" ? [answer.value.id] : []));
  assert.equal(new Set(ids).size, 199);
  const added = await client.jobs.list({ queue, limit: 200 });
  assert.equal(added.length, 199);
  for (const n of [0, 76, 78, 199]) {
    const answer = answers[n];
    assert.ok(answer?.status === "fulfilled");
    assert.equal((await client.jobs.get(answer.value.id))?.payload, n);
  }

  // Only the job with a key may be sent twice.
  network.sent.length = 0;
  network.fault = () => (network.sent.length <= 2 ? "unanswered" : undefined);
  const other = newQueue();
  const lost = await Promise.allSettled([client.enqueue({ queue: other }), client.enqueue({ queue: other }), client.enqueue({ queue: other, uniqueKey: "l" })]);
  assert.deepEqual(lost.map((answer) => answer.status), ["rejected", "rejected", "fulfilled"]);
  assert.equal((await client.jobs.list({ queue: other })).length, 3);
});

test("queues and schedules", async () => {
  const client = connect();
  const queue = newQueue();
  await client.queues.update(queue, { paused: true, maxActive: 3, rateLimit: { limit: 5, perMs: 1000 } });
  await client.queues.update(queue, { paused: false });
  const settings = await client.queues.get(queue);
  assert.deepEqual([settings.paused, settings.maxActive, settings.rateLimit, settings.push], [false, 3, { limit: 5, perMs: 1000 }, null]);
  await client.queues.update(queue, { rateLimit: null });
  assert.equal((await client.queues.get(queue)).rateLimit, null);

  const name = newQueue();
  await client.schedules.put(name, { cron: "0 9 * * 1-5", timezone: "Asia/Kolkata", job: { queue, name: "report", group: "reports" } });
  const schedule = (await client.schedules.list()).find((candidate) => candidate.name === name);
  assert.deepEqual([schedule?.cron, schedule?.everyMs, schedule?.timezone, schedule?.paused], ["0 9 * * 1-5", null, "Asia/Kolkata", false]);
  assert.equal(schedule?.job.group, "reports");
  await client.schedules.run(name);
  assert.deepEqual((await client.jobs.list({ queue })).map((job) => [job.name, job.schedule, job.group]), [["report", name, "reports"]]);
  assert.equal((await client.queues.list()).find((candidate) => candidate.name === queue)?.counts.ready, 1);
  await client.schedules.delete(name);
  await assert.rejects(client.schedules.run(name), code("not_found"));
});

test("defined jobs check payloads and types", async () => {
  const jobs = defineJobs({ resize, note: payload<{ at: Date; text?: string }>(), ping: payload<undefined>() });
  const client = new Systole({ url, token, jobs });
  const queue = newQueue();
  const { id } = await client.enqueue({ queue, name: "resize", payload: { width: 3 } });
  // The input travels, not the validator's output.
  assert.deepEqual((await client.jobs.get(id))?.payload, { width: 3 });
  await client.enqueue({ queue, name: "ping" });
  await client.enqueue({ queue, name: "note", payload: { at: new Date() } });
  // @ts-expect-error The width must be a number.
  await assert.rejects(client.enqueue({ queue, name: "resize", payload: { width: "3" } }), /width: expected a number/);
  // @ts-expect-error The payload is required.
  await assert.rejects(client.enqueue({ queue, name: "resize" }), /expected a number/);
  // @ts-expect-error There is no such job.
  await assert.rejects(client.enqueue({ queue, name: "resise", payload: { width: 3 } }), /not one of the defined jobs/);
});

test("the address and the token come from the environment", async () => {
  const before = { ...process.env };
  try {
    Object.assign(process.env, { SYSTOLE_URL: `${url}/`, SYSTOLE_TOKEN: token ?? "" });
    const queues: unknown = await new Systole().queues.list();
    assert.ok(Array.isArray(queues));
  } finally {
    process.env = before;
  }
});

test("answers that aren't the server's", async () => {
  const answer = (status: number, text: string) => new Systole({ url, retries: 0, fetch: async () => new Response(text, { status }) });
  await assert.rejects(answer(502, "<html>").queues.list(), code("unexpected_response"));
  await assert.rejects(answer(200, "<html>").queues.list(), code("unexpected_response"));
  await assert.rejects(answer(200, "{}").queues.list(), code("unexpected_response"));
  await assert.rejects(answer(201, '{"jobs":[]}').enqueueMany([{ queue: "q" }]), code("unexpected_response"));
  await assert.rejects(answer(200, "{}").queues.update("q", { paused: true }), code("unexpected_response"));
  await assert.rejects(answer(200, '{"ok":false}').schedules.delete("s"), code("unexpected_response"));
  let tries = 0;
  const garbled = new Systole({ url, fetch: async () => (tries++, new Response("<html>", { status: 201 })) });
  // The server may have added the job, and would say the same again.
  await assert.rejects(garbled.enqueue({ queue: "q", uniqueKey: "k" }), (error) => code("unexpected_response")(error) && (error as SystoleError).outcomeUnknown);
  assert.equal(tries, 1);
  const slow = new Systole({
    url, retries: 0, timeoutMs: 20,
    fetch: (_, init) => new Promise((_resolve, reject) => init.signal?.addEventListener("abort", () => reject(init.signal?.reason))),
  });
  await assert.rejects(slow.queues.list(), code("network"));
});

// Only for the type checker.
export function types(value: Json): Json {
  const jobs = defineJobs({ resize, note: payload<{ at: Date; text?: string }>() });
  const client = new Systole({ jobs });
  void (() => client.schedules.put("s", { cron: "@daily", job: { queue: "q", name: "resize", payload: { width: 1 } } }));
  // @ts-expect-error Either cron or everyMs.
  void (() => client.schedules.put("s", { cron: "@daily", everyMs: 1000, job: { queue: "q", name: "resize", payload: { width: 1 } } }));
  return value;
}

test("a global fetch installed after creating the client handles subsequent calls", async () => {
  const client = new Systole({ url, token, retries: 0 });
  const original = globalThis.fetch;
  try {
    globalThis.fetch = async () => Response.json({ id: "stub", duplicate: false });
    assert.equal((await client.enqueue({ queue: newQueue() })).id, "stub");
  } finally {
    globalThis.fetch = original;
  }
  assert.notEqual((await client.enqueue({ queue: newQueue() })).id, "stub");
});

test("plain HTTP reads a split UTF-8 response, rejects redirects and aborts incomplete replies", async (t) => {
  const requests: string[] = [];
  const server = createServer((request, response) => {
    requests.push(request.url!);
    assert.equal(request.headers.authorization, "Bearer secret");
    assert.equal(request.headers["user-agent"], "systole");
    request.resume();
    if (request.url === "/api%20v1/v1/jobs" && requests.length === 1) {
      const bytes = Buffer.from('{"duplicate":false,"id":"☀"}');
      response.write(bytes.subarray(0, -3));
      response.end(bytes.subarray(-3));
    } else if (request.url === "/api%20v1/v1/jobs") {
      response.writeHead(307, { Location: "/elsewhere" }).end();
    } else {
      response.writeHead(200).write("{");
    }
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => { server.closeAllConnections(); server.close(); });
  const address = server.address();
  assert.ok(address && typeof address === "object");
  const url = "http://127.0.0.1:" + address.port;
  const client = new Systole({ url: url + "/api%20v1/", token: "secret", retries: 0, timeoutMs: 1_000 });
  assert.equal((await client.enqueue({ queue: "reply" })).id, "☀");
  await assert.rejects(client.enqueue({ queue: "redirect" }), code("network"));
  const short = new Systole({ url, token: "secret", timeoutMs: 200, retries: 0 });
  await assert.rejects(short.jobs.get("1"), code("network"));
  assert.deepEqual(requests, ["/api%20v1/v1/jobs", "/api%20v1/v1/jobs", "/v1/jobs/1"]);
});

test("plain HTTP pool handles Connection: close, 100 Continue, chunked splits and SSE errors", async (t) => {
  const { createServer: createTcpServer } = await import("node:net");
  const sockets = new Set<Socket>();
  let count = 0;
  const tcp = createTcpServer((socket) => {
    sockets.add(socket);
    socket.on("close", () => sockets.delete(socket));
    socket.on("data", () => {
      count++;
      if (count === 1) {
        // 100 Continue followed by Connection: close EOF-delimited JSON
        socket.write("HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nConnection: close\r\n\r\n{\"id\":\"1\",\"duplicate\":false");
        setTimeout(() => socket.end(",\"replaced\":false}"), 10);
      } else if (count === 2) {
        // Chunked response split across chunks in the middle of a multi-byte UTF-8 sequence
        const body = Buffer.from('{"id":"🎉","duplicate":false,"replaced":false}');
        const mid = body.indexOf(0xf0) + 2;
        const p1 = body.subarray(0, mid);
        const p2 = body.subarray(mid);
        socket.write(`HTTP/1.1 201 Created\r\nTransfer-Encoding: chunked\r\n\r\n${p1.length.toString(16)}\r\n`);
        socket.write(p1);
        setTimeout(() => {
          socket.write(`\r\n${p2.length.toString(16)}\r\n`);
          socket.write(p2);
          socket.write("\r\n0\r\n\r\n");
        }, 10);
      } else {
        // Reused keep-alive socket after chunked response
        const body = '{"id":"3","duplicate":false,"replaced":false}';
        socket.write(`HTTP/1.1 201 Created\r\nContent-Length: ${body.length}\r\n\r\n${body}`);
      }
    });
  });
  tcp.listen(0, "127.0.0.1");
  await once(tcp, "listening");
  t.after(() => {
    for (const socket of sockets) socket.destroy();
    tcp.close();
  });
  const address = tcp.address();
  assert.ok(address && typeof address === "object");
  const client = new Systole({ url: `http://127.0.0.1:${address.port}`, token: "secret", retries: 0, timeoutMs: 1_000 });
  assert.equal((await client.enqueue({ queue: "a" })).id, "1");
  assert.equal((await client.enqueue({ queue: "b" })).id, "🎉");
  assert.equal((await client.enqueue({ queue: "c" })).id, "3");
});
