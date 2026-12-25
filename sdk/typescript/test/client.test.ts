import assert from "node:assert/strict";
import { execFile, execFileSync } from "node:child_process";
import { once } from "node:events";
import { createServer } from "node:http";
import { createServer as createTcpServer, type Socket } from "node:net";
import { test } from "node:test";
import { promisify } from "node:util";
import { Transport } from "../src/http.ts";
import { Systole, SystoleError, defineJobs, payload, type Json, type StandardSchema } from "../src/index.ts";
import { Network, connect, newQueue, sleep, token, url } from "./harness.ts";

const execFileAsync = promisify(execFile);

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
  let slowGuard: ReturnType<typeof setTimeout> | undefined;
  try {
    await assert.rejects(
      Promise.race([
        slow.queues.list(),
        new Promise<never>((_, rej) => { slowGuard = setTimeout(() => rej(new Error("fetch timeout did not fire")), 500); }),
      ]),
      code("network"),
    );
  } finally {
    clearTimeout(slowGuard);
  }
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
  let shortGuard: ReturnType<typeof setTimeout> | undefined;
  try {
    await assert.rejects(
      Promise.race([
        short.jobs.get("1"),
        new Promise<never>((_, rej) => { shortGuard = setTimeout(() => rej(new Error("pool timeout did not fire")), 800); }),
      ]),
      code("network"),
    );
  } finally {
    clearTimeout(shortGuard);
  }
  assert.deepEqual(requests, ["/api%20v1/v1/jobs", "/api%20v1/v1/jobs", "/v1/jobs/1"]);
});

test("plain HTTP pool handles Connection: close, 100 Continue, chunked splits and keep-alive reuse", async (t) => {
  const sockets = new Set<Socket>();
  let connections = 0;
  let count = 0;
  const tcp = createTcpServer((socket) => {
    connections++;
    sockets.add(socket);
    socket.on("close", () => sockets.delete(socket));
    socket.on("data", () => {
      count++;
      if (count === 1) {
        // 100 Continue followed by Connection: close with Content-Length (server does NOT close first,
        // so the pool itself must honor Connection: close and open a new connection for request 2).
        const body = '{"id":"1","duplicate":false,"replaced":false}';
        socket.write(`HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: ${body.length}\r\n\r\n${body}`);
      } else if (count === 2) {
        // Chunked response split across chunks in the middle of a multi-byte UTF-8 sequence.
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
        // Reused keep-alive socket after chunked response.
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
  assert.equal(connections, 2, "Connection: close must open a fresh socket for the next request");
  assert.equal((await client.enqueue({ queue: "c" })).id, "3");
  assert.equal(connections, 2, "keep-alive chunked response should reuse the second socket");
});

test("package imports and enqueues through custom fetch without global Buffer", () => {
  const script = `
    delete globalThis.Buffer;
    const { Systole } = await import("./src/index.ts");
    let seenBody = "";
    const client = new Systole({
      url: "http://127.0.0.1:7717",
      token: "tok",
      retries: 0,
      fetch: async (_url, init) => {
        seenBody = String(init.body ?? "");
        return {
          status: 201,
          text: async () => JSON.stringify({ id: "42", duplicate: false }),
        };
      },
    });
    const res = await client.enqueue({ queue: "q", name: "n", payload: { text: "héllo 🚀" } });
    if (res.id !== "42" || !seenBody.includes("héllo 🚀")) process.exit(2);

    // Even without a custom fetch option, deleting Buffer must prevent NetPool from being used.
    let globalHits = 0;
    globalThis.fetch = async () => {
      globalHits++;
      return {
        status: 200,
        text: async () => JSON.stringify({ queues: [] }),
      };
    };
    const defaultClient = new Systole({ url: "http://127.0.0.1:1", token: "tok", retries: 0 });
    await defaultClient.queues.list();
    if (globalHits !== 1) process.exit(3);
  `;
  execFileSync(process.execPath, ["--input-type=module", "-e", script], {
    cwd: new URL("..", import.meta.url),
    timeout: 5_000,
    stdio: "pipe",
  });
});

test("token rejects control and non-ASCII characters", () => {
  for (const bad of ["a\x00b", "a\rb", "a\nb", "a\tb", "a\x7fb", "tokén", "tok🚀"]) {
    assert.throws(() => new Systole({ url: "http://127.0.0.1:7717", token: bad }), TypeError, JSON.stringify(bad));
  }
});

test("plain HTTP pool enforces Content-Length bytes, strict header validation, peer close, extra bytes and truncation", async (t) => {
  const sockets = new Set<Socket>();
  let connections = 0;
  let mode = "";
  let lastSocket: Socket | undefined;
  let observedCl = -1;
  let observedBodyBytes = -1;
  let observedParsed: unknown;
  const tcp = createTcpServer((socket) => {
    connections++;
    lastSocket = socket;
    sockets.add(socket);
    socket.on("error", () => {});
    socket.on("close", () => sockets.delete(socket));
    let buf = Buffer.alloc(0);
    socket.on("data", (chunk) => {
      buf = Buffer.concat([buf, chunk]);
      const sep = buf.indexOf("\r\n\r\n");
      if (sep === -1) return;
      const head = buf.subarray(0, sep).toString("latin1");
      const clMatch = /content-length:\s*(\d+)/i.exec(head);
      const cl = clMatch ? Number(clMatch[1]) : 0;
      if (buf.length < sep + 4 + cl) return;
      const bodySlice = buf.subarray(sep + 4, sep + 4 + cl);
      buf = buf.subarray(sep + 4 + cl);
      if (mode === "non-ascii") {
        observedCl = cl;
        observedBodyBytes = bodySlice.length;
        observedParsed = JSON.parse(bodySlice.toString("utf8"));
        const resp = '{"id":"1","duplicate":false}';
        socket.write(`HTTP/1.1 201 Created\r\nContent-Length: ${resp.length}\r\n\r\n${resp}`);
      } else if (mode === "extra-bytes") {
        const resp = '{"ok":true}';
        socket.write(`HTTP/1.1 200 OK\r\nContent-Length: ${resp.length}\r\n\r\n${resp}GARBAGE`);
      } else if (mode === "ok") {
        const resp = '{"ok":true}';
        socket.write(`HTTP/1.1 200 OK\r\nContent-Length: ${resp.length}\r\n\r\n${resp}`);
      } else if (mode === "truncated") {
        socket.end('HTTP/1.1 200 OK\r\nContent-Length: 40\r\n\r\n{"ok":true}');
      } else if (mode === "dup-cl-diff") {
        socket.write('HTTP/1.1 200 OK\r\nContent-Length: 11\r\nContent-Length: 12\r\n\r\n{"ok":true} ');
      } else if (mode === "dup-cl-same") {
        socket.write('HTTP/1.1 200 OK\r\nContent-Length: 11\r\nContent-Length: 11\r\n\r\n{"ok":true}');
      } else if (mode === "bad-cl") {
        socket.end('HTTP/1.1 200 OK\r\nContent-Length: 11x\r\nConnection: close\r\n\r\n{"ok":true}');
      } else if (mode === "empty-cl") {
        socket.end('HTTP/1.1 200 OK\r\nContent-Length: \r\nConnection: close\r\n\r\n{"ok":true}');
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

  // Non-ASCII body Content-Length must be in UTF-8 bytes, not UTF-16 code units.
  mode = "non-ascii";
  const payloadText = "héllo 世界 🚀";
  await client.enqueue({ queue: "q", name: "n", payload: payloadText });
  assert.ok(observedCl > JSON.stringify(payloadText).length);
  assert.equal(observedCl, observedBodyBytes);
  assert.equal((observedParsed as { payload: string }).payload, payloadText);

  // Extra trailing bytes after Content-Length must taint the socket so the next call opens a new one.
  const connBeforeExtra = connections;
  mode = "extra-bytes";
  await client.schedules.delete("s1");
  mode = "ok";
  await client.schedules.delete("s2");
  assert.equal(connections, connBeforeExtra + 1, "socket with trailing bytes must not be reused");

  // Peer closing an idle socket must be detected so the next request opens a fresh connection.
  const connBeforePeerClose = connections;
  const closed = once(lastSocket!, "close");
  lastSocket!.end();
  await closed;
  await new Promise((r) => setTimeout(r, 20));
  mode = "ok";
  await client.schedules.delete("s3");
  assert.equal(connections, connBeforePeerClose + 1, "peer-closed idle socket must not be reused");

  // Truncated Content-Length body must fail instead of returning partial JSON.
  mode = "truncated";
  await assert.rejects(client.schedules.delete("s4"), code("network"));

  // Duplicate differing Content-Length and non-plain-digit Content-Length must be rejected at once.
  for (const m of ["dup-cl-diff", "bad-cl", "empty-cl"]) {
    mode = m;
    await assert.rejects(client.schedules.delete(m), code("network"), m);
  }
  // Identical duplicate Content-Length is accepted.
  mode = "dup-cl-same";
  await client.schedules.delete("same");
});

test("plain HTTP pool honors abort, reports timeout in ms, unrefs idle sockets, and closes aborted streams", async (t) => {
  const sockets = new Set<Socket>();
  let mode: "hang" | "sse-open" | "sse-chunked-error" | "ok" = "hang";
  let lastSocket: Socket | undefined;
  const tcp = createTcpServer((socket) => {
    lastSocket = socket;
    sockets.add(socket);
    socket.on("error", () => {});
    socket.on("close", () => {
      sockets.delete(socket);
    });
    socket.on("data", () => {
      if (mode === "ok") {
        const body = '{"queues":[]}';
        socket.write(`HTTP/1.1 200 OK\r\nContent-Length: ${body.length}\r\n\r\n${body}`);
      } else if (mode === "sse-open") {
        socket.write("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n6\r\n: hi\n\n\r\n");
      } else if (mode === "sse-chunked-error") {
        // Chunked 401 error on an SSE connection that stays open after 0\r\n\r\n.
        const body = '{"error":{"code":"unauthorized","message":"bad token"}}';
        socket.write(`HTTP/1.1 401 Unauthorized\r\nTransfer-Encoding: chunked\r\n\r\n${Buffer.byteLength(body).toString(16)}\r\n${body}\r\n0\r\n\r\n`);
      }
      // mode === "hang": intentionally never replies.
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
  const baseUrl = `http://127.0.0.1:${address.port}`;

  // 1. Timeout fails quickly and includes milliseconds.
  mode = "hang";
  const started = Date.now();
  const slowClient = new Systole({ url: baseUrl, token: "secret", retries: 0, timeoutMs: 120 });
  let slowTimer: ReturnType<typeof setTimeout> | undefined;
  try {
    await assert.rejects(
      Promise.race([
        slowClient.queues.list(),
        new Promise<never>((_, rej) => { slowTimer = setTimeout(() => rej(new Error("pool timeout did not fire")), 600); }),
      ]),
      (error) => error instanceof SystoleError && error.code === "network" && /no answer in 120 ms/.test(error.message),
    );
  } finally {
    clearTimeout(slowTimer);
  }
  assert.ok(Date.now() - started < 1_000, "timeout must fail quickly");

  // 2. Abort rejects promptly with the abort reason and closes the socket.
  const transport = new Transport({ url: baseUrl, token: "secret", fetch: undefined, timeoutMs: 10_000, retries: 0 });
  const ac = new AbortController();
  const abortReason = new Error("stop-now");
  setTimeout(() => ac.abort(abortReason), 25);
  const abortStart = Date.now();
  await assert.rejects(
    Promise.race([
      transport.call({ method: "GET", path: "/v1/queues", repeatable: true, signal: ac.signal }),
      new Promise<never>((_, rej) => setTimeout(() => rej(new Error("pool abort did not fire")), 600)),
    ]),
    (error) => error === abortReason,
  );
  assert.ok(Date.now() - abortStart < 1_000, "abort must settle promptly");
  const abortSock = lastSocket!;
  if (!abortSock.destroyed) {
    await Promise.race([once(abortSock, "close"), new Promise((_, rej) => setTimeout(() => rej(new Error("socket stayed open")), 500))]);
  }
  assert.equal(abortSock.destroyed, true);

  // 3. Chunked error on an open SSE stream reports the real error, not "the event stream went quiet".
  mode = "sse-chunked-error";
  const sseAbort = new AbortController();
  const quietTimer = setTimeout(() => sseAbort.abort(new Error("the event stream went quiet")), 500);
  try {
    await assert.rejects(
      transport.open("/v1/events", sseAbort.signal),
      (error) => error instanceof SystoleError && error.code === "unauthorized" && error.message.includes("bad token"),
    );
  } finally {
    clearTimeout(quietTimer);
  }

  // 4. Aborting an open SSE stream closes its underlying TCP socket promptly.
  mode = "sse-open";
  const streamAc = new AbortController();
  const stream = await transport.open("/v1/events", streamAc.signal);
  const sseSock = lastSocket!;
  const iter = stream[Symbol.asyncIterator]();
  const first = await iter.next();
  assert.equal(first.done, false);
  const streamClosed = once(sseSock, "close");
  streamAc.abort(new Error("done"));
  await Promise.race([streamClosed, new Promise((_, rej) => setTimeout(() => rej(new Error("stream socket stayed open")), 500))]);
  assert.equal(sseSock.destroyed, true);

  // 5. Idle pooled sockets must be unref'd so a Node process exits without waiting 30 s.
  mode = "ok";
  const child = `
    const { Systole } = await import("./src/index.ts");
    const c = new Systole({ url: ${JSON.stringify(baseUrl)}, token: "secret", retries: 0 });
    await c.queues.list();
  `;
  await execFileAsync(process.execPath, ["--input-type=module", "-e", child], {
    cwd: new URL("..", import.meta.url),
    timeout: 3_000,
  });
});

test("plain HTTP pool enforces head and stream caps, allows 25 MiB body, and validates chunks and trailers", async (t) => {
  const sockets = new Set<Socket>();
  type Mode =
    | "big-head"
    | "body-25m"
    | "big-stream-chunk-ok"
    | "big-stream-header"
    | "stream-big-502-cl"
    | "stream-big-502-chunked"
    | "many-one-byte-chunks"
    | "bad-chunk-crlf"
    | "bad-stream-chunk-crlf"
    | "split-trailers"
    | "ok";
  let mode: Mode = "big-head";
  let connections = 0;
  let trailerSecondSent = false;
  let releaseTrailer: (() => void) | undefined;
  const tcp = createTcpServer((socket) => {
    connections++;
    sockets.add(socket);
    socket.on("error", () => {});
    socket.on("close", () => sockets.delete(socket));
    socket.on("data", () => {
      if (mode === "big-head") {
        socket.write("HTTP/1.1 200 OK\r\nX-Pad: " + "a".repeat(70 * 1024) + "\r\n\r\n");
      } else if (mode === "body-25m") {
        // Declared ~25 MiB JSON response (e.g. a large jobs.get with many steps and attempt errors).
        const prefix = '{"queues":[{"name":"';
        const suffix = '"}]}';
        const padLen = 25 * 1024 * 1024;
        const total = prefix.length + padLen + suffix.length;
        socket.write(`HTTP/1.1 200 OK\r\nContent-Length: ${total}\r\n\r\n${prefix}`);
        const block = Buffer.alloc(1024 * 1024, 97); // 1 MiB of 'a'
        for (let i = 0; i < 25; i++) socket.write(block);
        socket.write(suffix);
      } else if (mode === "big-stream-chunk-ok") {
        // Proxy joins >100 KiB of valid SSE events into a single HTTP chunk: must pass through.
        const event = "event: ready\ndata: {\"queue\":\"q\"}\n\n";
        const body = event.repeat(Math.ceil((100 * 1024) / event.length));
        socket.write(`HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n${Buffer.byteLength(body).toString(16)}\r\n${body}\r\n0\r\n\r\n`);
      } else if (mode === "big-stream-header") {
        // Unterminated chunk-size line exceeding 64 KiB must fail.
        socket.write("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n" + "0".repeat(70 * 1024));
      } else if (mode === "stream-big-502-cl") {
        // Oversized non-200 error page must still report its HTTP 502 status.
        const page = "<html>" + "x".repeat(100 * 1024) + "</html>";
        socket.write(`HTTP/1.1 502 Bad Gateway\r\nContent-Length: ${page.length}\r\n\r\n${page}`);
      } else if (mode === "stream-big-502-chunked") {
        socket.write("HTTP/1.1 502 Bad Gateway\r\nTransfer-Encoding: chunked\r\n\r\n");
        const chunk = "x".repeat(40 * 1024);
        const frame = `${chunk.length.toString(16)}\r\n${chunk}\r\n`;
        socket.write(frame + frame + "0\r\n\r\n");
      } else if (mode === "many-one-byte-chunks") {
        socket.write("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n");
        const json = JSON.stringify({ queues: Array.from({ length: 250 }, (_, i) => ({ name: `q${i}` })) });
        let wire = "";
        for (let i = 0; i < json.length; i++) wire += `1\r\n${json[i]}\r\n`;
        wire += "0\r\n\r\n";
        socket.write(wire);
      } else if (mode === "bad-chunk-crlf") {
        socket.write("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n{}XX0\r\n\r\n");
      } else if (mode === "bad-stream-chunk-crlf") {
        socket.write("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n6\r\n: hi\n\nXX0\r\n\r\n");
      } else if (mode === "split-trailers") {
        socket.write("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nd\r\n{\"queues\":[]}\r\n0\r\nX-Trailer-A: 1\r\n");
        releaseTrailer = () => {
          trailerSecondSent = true;
          socket.write("X-Trailer-B: 2\r\n\r\n");
        };
      } else if (mode === "ok") {
        const body = '{"queues":[]}';
        socket.write(`HTTP/1.1 200 OK\r\nContent-Length: ${body.length}\r\n\r\n${body}`);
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
  const baseUrl = `http://127.0.0.1:${address.port}`;
  const client = new Systole({ url: baseUrl, token: "secret", retries: 0, timeoutMs: 5_000 });
  const transport = new Transport({ url: baseUrl, token: "secret", fetch: undefined, timeoutMs: 5_000, retries: 0 });

  mode = "big-head";
  await assert.rejects(client.queues.list(), (error) => error instanceof SystoleError && error.code === "network" && /64 KiB/.test(error.message));

  mode = "body-25m";
  const bigAns = (await transport.call({ method: "GET", path: "/v1/queues", repeatable: true })) as { queues: Array<{ name: string }> };
  assert.equal(bigAns.queues[0]!.name.length, 25 * 1024 * 1024);

  mode = "big-stream-chunk-ok";
  {
    const ac = new AbortController();
    const stream = await transport.open("/v1/events", ac.signal);
    let totalBytes = 0;
    for await (const chunk of stream) totalBytes += chunk.byteLength;
    assert.ok(totalBytes >= 100 * 1024, `expected >= 100 KiB SSE chunk to stream through, got ${totalBytes}`);
  }

  mode = "big-stream-header";
  {
    const ac = new AbortController();
    const stream = await transport.open("/v1/events", ac.signal);
    const capTimer = setTimeout(() => ac.abort(new Error("stream chunk header cap did not fire")), 500);
    try {
      await assert.rejects(async () => {
        for await (const _chunk of stream) {
          // keep reading until cap triggers
        }
      }, /64 KiB/);
    } finally {
      clearTimeout(capTimer);
    }
  }

  for (const m of ["stream-big-502-cl", "stream-big-502-chunked"] as const) {
    mode = m;
    const ac = new AbortController();
    await assert.rejects(
      transport.open("/v1/events", ac.signal),
      (error) => error instanceof SystoleError && error.code === "unexpected_response" && error.status === 502,
    );
  }

  mode = "many-one-byte-chunks";
  const many = await transport.call({ method: "GET", path: "/v1/queues", repeatable: true });
  assert.equal((many as { queues: unknown[] }).queues.length, 250);

  mode = "bad-chunk-crlf";
  await assert.rejects(
    transport.call({ method: "GET", path: "/v1/queues", repeatable: true }),
    (error) => error instanceof SystoleError && error.code === "network" && /malformed chunked/.test(error.message),
  );

  mode = "bad-stream-chunk-crlf";
  {
    const ac = new AbortController();
    const stream = await transport.open("/v1/events", ac.signal);
    await assert.rejects(async () => {
      for await (const _chunk of stream) {
        // read until trailing CRLF check fails
      }
    }, /malformed chunked/);
  }

  // Chunked trailers must not finish the response before the final CRLF, and must keep the socket reusable.
  mode = "split-trailers";
  const connsBefore = connections;
  let trailerResolved = false;
  const trailerReq = transport.call({ method: "GET", path: "/v1/queues", repeatable: true }).then((res) => {
    trailerResolved = true;
    return res;
  });
  await sleep(30);
  assert.equal(trailerResolved, false, "chunked response with trailers resolved before final CRLF");
  assert.equal(trailerSecondSent, false);
  releaseTrailer!();
  const trailerRes = (await trailerReq) as { queues: unknown[] };
  assert.deepEqual(trailerRes.queues, []);
  mode = "ok";
  const afterTrailer = (await transport.call({ method: "GET", path: "/v1/queues", repeatable: true })) as { queues: unknown[] };
  assert.deepEqual(afterTrailer.queues, []);
  assert.equal(connections, connsBefore + 1, "keep-alive socket after trailers should be reused cleanly");
});

test("merged enqueue isolates forbidden jobs without failing neighbours", async () => {
  const seenPaths: string[] = [];
  const client = new Systole({
    url, token, retries: 0,
    fetch: async (address, init) => {
      const { pathname } = new URL(address);
      seenPaths.push(pathname);
      const body = JSON.parse(String(init.body));
      if (pathname === "/v1/jobs/batch") {
        if (body.jobs.some((j: { queue: string }) => j.queue === "b")) {
          return Response.json({ error: { code: "forbidden", message: "queue b denied" } }, { status: 403 });
        }
        return Response.json({ jobs: body.jobs.map((j: { payload: string }) => ({ id: `id-${j.payload}`, duplicate: false })) }, { status: 201 });
      }
      if (body.queue === "b") {
        return Response.json({ error: { code: "forbidden", message: "queue b denied" } }, { status: 403 });
      }
      return Response.json({ id: `id-${body.payload}`, duplicate: false }, { status: 201 });
    },
  });
  const [a1, b, a2] = await Promise.allSettled([
    client.enqueue({ queue: "a", payload: "1" }),
    client.enqueue({ queue: "b", payload: "2" }),
    client.enqueue({ queue: "a", payload: "3" }),
  ]);
  assert.equal(a1.status, "fulfilled");
  assert.equal(a1.value.id, "id-1");
  assert.equal(b.status, "rejected");
  assert.ok(b.reason instanceof SystoleError && b.reason.code === "forbidden");
  assert.equal(a2.status, "fulfilled");
  assert.equal(a2.value.id, "id-3");
  assert.ok(seenPaths.includes("/v1/jobs/batch"));
});

test("plain HTTP pool survives thousands of 100 Continue responses without stack overflow", async (t) => {
  const sockets = new Set<Socket>();
  const tcp = createTcpServer((socket) => {
    sockets.add(socket);
    socket.on("error", () => {});
    socket.on("close", () => sockets.delete(socket));
    socket.on("data", () => {
      const continues = "HTTP/1.1 100 Continue\r\n\r\n".repeat(15_000);
      const body = '{"queues":[]}';
      socket.write(`${continues}HTTP/1.1 200 OK\r\nContent-Length: ${body.length}\r\n\r\n${body}`);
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
  const client = new Systole({ url: `http://127.0.0.1:${address.port}`, token: "secret", retries: 0, timeoutMs: 5_000 });
  const queues = await client.queues.list();
  assert.deepEqual(queues, []);
});
