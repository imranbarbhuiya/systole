// Pure functions: these need no server.
import assert from "node:assert/strict";
import { createHmac } from "node:crypto";
import net from "node:net";
import { test } from "node:test";
import { EventParser } from "../src/events.ts";
import { WebhookVerificationError, verifyWebhook } from "../src/index.ts";
import { byteLength, checkName, checkText } from "../src/json.ts";
import { NetPool } from "../src/net-pool.ts";
import { parseTraceparent } from "../src/traceparent.ts";
import { readClaimedList, readCompleteResponse, readEnqueuedList, readEnqueuedRaw } from "../src/wire.ts";

test("events parse the same however the chunks fall", () => {
  const stream = ': hi\n\nevent: ready\r\ndata: {"queue":"mail"}\r\n\r\nevent: cancelled\ndata: {"id":"1",\ndata: "queue":"mail"}\n\ndata: broken\n\n';
  const expected = [
    { event: "ready", data: { queue: "mail" } },
    { event: "cancelled", data: { id: "1", queue: "mail" } },
  ];
  for (let size = 1; size <= stream.length; size++) {
    const parser = new EventParser();
    const events = [];
    for (let i = 0; i < stream.length; i += size) events.push(...parser.push(stream.slice(i, i + size)));
    assert.deepEqual(events, expected, `chunks of ${size}`);
  }
});

test("an event line without an end stops the stream", () => {
  const parser = new EventParser();
  for (let i = 0; i < 4; i++) parser.push(" ".repeat(16 * 1024));
  assert.throws(() => parser.push(" "), /too long/);
});

test("an event with too many data lines stops the stream", () => {
  const parser = new EventParser();
  const line = `data: ${"x".repeat(16 * 1024 - 1)}\n`;
  // Completed events separated by blank lines reset the counter.
  for (let i = 0; i < 8; i++) parser.push(`${line}\n`);
  // Unfinished data lines exceeding 64 KiB throw.
  for (let i = 0; i < 4; i++) parser.push(line);
  assert.throws(() => parser.push("data: x\n"), /too large/);
  // Multi-byte characters count UTF-8 bytes, not UTF-16 code units.
  const utf8Parser = new EventParser();
  const emojiLine = `data: ${"🎉".repeat(4 * 1024 - 1)}\n`; // 16380 B UTF-8, 8190 UTF-16 code units
  for (let i = 0; i < 4; i++) utf8Parser.push(emojiLine);
  assert.throws(() => utf8Parser.push(`data: ${"x".repeat(20)}\n`), /too large/);
});

test("webhooks need the right secret, body, id and time", async () => {
  const key = Buffer.from("a very secret key of some length");
  const secret = `whsec_${key.toString("base64")}`;
  const body = JSON.stringify({ id: "42", queue: "mail", name: "welcome", attempt: 1, payload: { to: "ada é" } });
  const now = Math.floor(Date.now() / 1000);
  const headers = (timestamp = now, text = body) => ({
    "webhook-id": "42",
    "webhook-timestamp": String(timestamp),
    "webhook-signature": `v1,bm90IGl0 v1a,xx v1,${createHmac("sha256", key).update(`42.${timestamp}.${text}`).digest("base64")}`,
  });
  const expected = { id: "42", queue: "mail", name: "welcome", attempt: 1, payload: { to: "ada é" }, traceparent: null };
  assert.deepEqual(await verifyWebhook({ secret, headers: headers(), body }), expected);
  assert.deepEqual(await verifyWebhook({ secret: ["whsec_b2xk", secret], headers: new Headers(headers()), body: Buffer.from(body) }), expected);

  const traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
  for (const [sent, read] of [[traceparent, traceparent], [`${traceparent}-more`, null], ["", null]] as const) {
    assert.equal((await verifyWebhook({ secret, headers: { ...headers(), traceparent: sent }, body })).traceparent, read);
    assert.equal((await verifyWebhook({ secret, headers: new Headers({ ...headers(), traceparent: sent }), body })).traceparent, read);
  }

  const refused = (options: Parameters<typeof verifyWebhook>[0]) => assert.rejects(verifyWebhook(options), WebhookVerificationError);
  await refused({ secret: "whsec_b2xk", headers: headers(), body });
  await refused({ secret, headers: headers(), body: `${body} ` });
  await refused({ secret, headers: { ...headers(), "webhook-id": "43" }, body });
  await refused({ secret, headers: headers(now - 400), body });
  await refused({ secret, headers: headers(now + 400), body });
  await refused({ secret, headers: { ...headers(), "webhook-timestamp": "NaN" }, body });
  await refused({ secret, headers: {}, body });
  await refused({ secret, headers: headers(now, "[]"), body: "[]" });
  await assert.rejects(verifyWebhook({ secret: "whsec_", headers: headers(), body }), TypeError);
});

test("a traceparent is read by the rules of the server", () => {
  const trace = "4bf92f3577b34da6a3ce929d0e0e4736";
  const span = "00f067aa0ba902b7";
  assert.deepEqual(parseTraceparent(`00-${trace}-${span}-01`), { traceId: trace, spanId: span, flags: 1 });
  assert.deepEqual(parseTraceparent(`cc-${trace}-${span}-03-what the~future`.replace(/ /g, "_")), { traceId: trace, spanId: span, flags: 3 });
  for (const bad of [
    "",
    `00-${trace}-${span}`,
    `00-${trace}-${span}-01-x`,
    `00-${trace}-${span}-01\n`,
    `ff-${trace}-${span}-01`,
    `00-${trace.toUpperCase()}-${span}-01`,
    `00-${"0".repeat(32)}-${span}-01`,
    `00-${trace}-${"0".repeat(16)}-01`,
    `cc-${trace}-${span}-01x`,
    `cc-${trace}-${span}-01-a b`,
    `cc-${trace}-${span}-01-${"x".repeat(145)}`,
  ]) {
    assert.equal(parseTraceparent(bad), undefined, bad);
  }
});

// The example that the Standard Webhooks libraries test with. Its body is no job, which only a
// request with a good signature gets to hear.
test("webhooks match a known signature", async () => {
  const headers = {
    "webhook-id": "msg_p5jXN8AQM9LWM0D4loKWxJek",
    "webhook-timestamp": "1614265330",
    "webhook-signature": "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=",
  };
  const options = { secret: "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw", headers, toleranceSeconds: Infinity };
  await assert.rejects(verifyWebhook({ ...options, body: '{"test": 2432232314}' }), /the body is not a job/);
  await assert.rejects(verifyWebhook({ ...options, body: '{"test": 2432232315}' }), /No signature matches/);
});

test("checkText, checkName and byteLength enforce UTF-8 limits and control characters", () => {
  assert.equal(byteLength("hello"), 5);
  assert.equal(byteLength("é☀🎉"), 2 + 3 + 4);
  assert.equal(checkText("k", "a".repeat(200)), "a".repeat(200));
  assert.equal(checkText("k", "🎉".repeat(50)), "🎉".repeat(50));
  assert.throws(() => checkText("k", ""), TypeError);
  assert.throws(() => checkText("k", "a".repeat(201)), TypeError);
  assert.throws(() => checkText("k", "🎉".repeat(50) + "a"), TypeError);
  for (const bad of ["a\x00b", "a\nb", "a\x1fb", "a\x7fb", "a\u0080b", "a\u009fb"]) {
    assert.throws(() => checkText("k", bad), TypeError);
  }
  assert.equal(checkText("k", "."), ".");
  assert.equal(checkText("k", ".."), "..");
  assert.throws(() => checkName("q", "."), TypeError);
  assert.throws(() => checkName("q", ".."), TypeError);
  assert.equal(checkName("q", ".hidden"), ".hidden");
});

test("raw wire readers validate shapes identically to Fields", () => {
  assert.deepEqual(readEnqueuedRaw({ id: "1", duplicate: false }), { id: "1", duplicate: false, replaced: false });
  assert.deepEqual(readEnqueuedList({ jobs: [{ id: "1", duplicate: true, replaced: true }] }), [{ id: "1", duplicate: true, replaced: true }]);
  assert.throws(() => readEnqueuedRaw({ id: 1, duplicate: false }), /usable id/);
  assert.throws(() => readEnqueuedRaw({ id: "1", duplicate: false, replaced: "yes" }), /usable replaced/);

  const claimed = readClaimedList({
    jobs: [{ id: "2", lease: "2.1", queue: "q", group: null, name: "", payload: 1, attempt: 1, max_attempts: 5, lease_until: 100, steps: [], signals: [], after: null, on_lost: "retry", traceparent: null }],
  });
  assert.equal(claimed.length, 1);
  assert.deepEqual([claimed[0]!.id, claimed[0]!.onLost, claimed[0]!.steps, claimed[0]!.signals], ["2", "retry", [], []]);
  assert.throws(() => readClaimedList({ jobs: [{ id: "2" }] }), /usable lease/);

  const completed = readCompleteResponse({ results: [{ ok: true }, { error: { code: "lease_lost", message: "gone" } }] }, false);
  assert.deepEqual(completed.results, [null, { code: "lease_lost", message: "gone" }]);
  assert.throws(() => readCompleteResponse({ results: [{ ok: false }] }, false), /usable ok/);
});

test("NetPool closes idle sockets after idleMs", async () => {
  let closed!: () => void;
  const socketClosed = new Promise<void>((r) => { closed = r; });
  const sockets = new Set<net.Socket>();
  const server = net.createServer((sock) => {
    sockets.add(sock);
    sock.on("data", () => {
      sock.write("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}");
    });
    sock.once("close", () => {
      sockets.delete(sock);
      closed();
    });
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  const { port } = server.address() as net.AddressInfo;
  const pool = new NetPool(net, "127.0.0.1", port, `127.0.0.1:${port}`, "", undefined, 40);
  try {
    const res = await pool.request("GET", "/v1/health", undefined, 2000);
    assert.equal(res.status, 200);
    const closedInTime = await Promise.race([
      socketClosed.then(() => true),
      new Promise<boolean>((r) => setTimeout(() => r(false), 500)),
    ]);
    assert.equal(closedInTime, true, "idle socket was not closed after idleMs");
  } finally {
    for (const s of sockets) s.destroy();
    server.close();
  }
});

test("NetPool enforces maxBodyBytes for Content-Length, chunked and EOF bodies", async () => {
  const sockets = new Set<net.Socket>();
  let mode: "cl" | "chunked" | "eof" = "cl";
  const server = net.createServer((sock) => {
    sockets.add(sock);
    sock.on("error", () => {});
    sock.once("close", () => sockets.delete(sock));
    sock.on("data", () => {
      if (mode === "cl") {
        sock.write("HTTP/1.1 200 OK\r\nContent-Length: 40000\r\n\r\n{}");
      } else if (mode === "chunked") {
        const piece = "a".repeat(20_000);
        const frame = `${piece.length.toString(16)}\r\n${piece}\r\n`;
        sock.write(`HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n${frame}${frame}0\r\n\r\n`);
      } else {
        sock.write("HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n" + "a".repeat(40_000));
        sock.end();
      }
    });
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  const { port } = server.address() as net.AddressInfo;
  const pool = new NetPool(net, "127.0.0.1", port, `127.0.0.1:${port}`, "", undefined, 30_000, 32 * 1024);
  try {
    for (const m of ["cl", "chunked", "eof"] as const) {
      mode = m;
      await assert.rejects(pool.request("GET", "/v1/queues", undefined, 2000), /exceeds 32768 bytes/);
    }
  } finally {
    for (const s of sockets) s.destroy();
    server.close();
  }
});

test("NetPool drops an idle socket that sends unexpected data", async () => {
  const sockets = new Set<net.Socket>();
  let connections = 0;
  let firstSock!: net.Socket;
  let firstClosed!: () => void;
  const firstClosedPromise = new Promise<void>((r) => { firstClosed = r; });
  const server = net.createServer((sock) => {
    sockets.add(sock);
    connections++;
    if (connections === 1) {
      firstSock = sock;
      sock.once("close", () => firstClosed());
    }
    sock.on("error", () => {});
    sock.once("close", () => sockets.delete(sock));
    sock.on("data", () => {
      sock.write("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}");
    });
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  const { port } = server.address() as net.AddressInfo;
  const pool = new NetPool(net, "127.0.0.1", port, `127.0.0.1:${port}`, "", undefined, 30_000);
  try {
    const first = await pool.request("GET", "/v1/health", undefined, 2000);
    assert.equal(first.status, 200);
    // Socket is now idle in the pool; push unsolicited bytes from the server.
    firstSock.write("UNSOLICITED\r\n");
    const closedInTime = await Promise.race([
      firstClosedPromise.then(() => true),
      new Promise<boolean>((r) => setTimeout(() => r(false), 500)),
    ]);
    assert.equal(closedInTime, true, "pool did not close idle socket after unexpected data");
    const second = await pool.request("GET", "/v1/health", undefined, 2000);
    assert.equal(second.status, 200);
    assert.equal(second.text, "{}");
    assert.equal(connections, 2, "pool must open a fresh socket after dropping tainted idle socket");
  } finally {
    for (const s of sockets) s.destroy();
    server.close();
  }
});

test("NetPool reads an EOF-delimited body on Connection: close", async () => {
  const sockets = new Set<net.Socket>();
  const server = net.createServer((sock) => {
    sockets.add(sock);
    sock.setNoDelay(true);
    sock.on("error", () => {});
    sock.once("close", () => sockets.delete(sock));
    sock.on("data", () => {
      sock.write("HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n{\"ok\":");
      setTimeout(() => {
        sock.write("true}");
        sock.end();
      }, 15);
    });
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  const { port } = server.address() as net.AddressInfo;
  const pool = new NetPool(net, "127.0.0.1", port, `127.0.0.1:${port}`, "", undefined, 30_000);
  try {
    const res = await pool.request("GET", "/v1/health", undefined, 2000);
    assert.equal(res.status, 200);
    assert.equal(res.text, '{"ok":true}');
  } finally {
    for (const s of sockets) s.destroy();
    server.close();
  }
});

test("NetPool reads a Content-Length body after a head split over packets", async () => {
  const sockets = new Set<net.Socket>();
  let connections = 0;
  let reqs = 0;
  const server = net.createServer((sock) => {
    sockets.add(sock);
    connections++;
    sock.setNoDelay(true);
    sock.on("error", () => {});
    sock.once("close", () => sockets.delete(sock));
    sock.on("data", () => {
      reqs++;
      if (reqs === 1) {
        // Packet 1: partial head; packet 2: rest of head + partial body; packet 3: rest of body.
        sock.write("HTTP/1.1 200 OK\r\nContent-");
        setTimeout(() => sock.write('Length: 11\r\n\r\n{"ok":'), 15);
        setTimeout(() => sock.write("true}"), 30);
      } else {
        sock.write('HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}');
      }
    });
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  const { port } = server.address() as net.AddressInfo;
  const pool = new NetPool(net, "127.0.0.1", port, `127.0.0.1:${port}`, "", undefined, 30_000);
  try {
    const res1 = await pool.request("GET", "/v1/health", undefined, 2000);
    assert.equal(res1.status, 200);
    assert.equal(res1.text, '{"ok":true}');
    const res2 = await pool.request("GET", "/v1/health", undefined, 2000);
    assert.equal(res2.status, 200);
    assert.equal(res2.text, "{}");
    assert.equal(connections, 1, "keep-alive socket should be reused after split head + body");
  } finally {
    for (const s of sockets) s.destroy();
    server.close();
  }
});
