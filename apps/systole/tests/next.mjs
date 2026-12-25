// node apps/systole/tests/next.mjs ./systole
import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { exchange, start } from "./server.mjs";

const dir = await mkdtemp(join(tmpdir(), "systole-next-"));
const s = await start(dir, "owner");
let stopped = false;
async function send(path, body, method = "POST", status = 200, token = "owner") {
  const r = await exchange(s, method, "/v1/" + path, body, { Authorization: "Bearer " + token });
  assert.equal(r.status, status, path + ": " + r.body.slice(0, 180));
  return JSON.parse(r.body);
}
async function commits() {
  const { body } = await exchange(s, "GET", "/metrics");
  return Number(body.match(/^systole_commit_seconds_count (\d+)/m)[1]);
}
const add = (queue, extra = {}) => send("jobs", { queue, ...extra }, "POST", 201);
const next = (queue, extra = {}) => send("next", { queues: [queue], ...extra });
const finish = ({ id, lease }) => send("jobs/" + id + "/complete", { lease });

try {
  // On a fresh server the next periodic tick is a second away. The enqueue
  // must bring it forward, or the half-second wait will return empty.
  const timer = next("timer", { lease_ms: 2000 });
  const scheduled = await add("timer", { delay_ms: 100 });
  assert.equal((await timer).jobs[0]?.id, scheduled.id, "missed the nearer deadline");

  await send("next", { queues: ["bad"], lease_ms: -1 }, "POST", 400);
  assert.deepEqual((await next("empty", { lease_ms: 1000 })).jobs, []);
  const first = next("ready");
  await sleep(60);
  const second = next("ready");
  await sleep(60);
  assert.deepEqual((await send("claim", { queues: ["ready"] })).jobs, []);
  const before = await commits();
  const { id } = await add("ready");
  assert.equal((await first).jobs[0].id, id);
  assert.equal(await commits(), before + 1, "the enqueue and the lease share one flush");
  const later = await add("ready");
  assert.equal((await second).jobs[0].id, later.id);

  await send("queues/capped", { paused: true, max_active: 1 }, "PUT");
  const paused = next("capped", { limit: 2 });
  await add("capped");
  await add("capped");
  await sleep(50);
  assert.equal((await send("queues/capped", undefined, "GET")).counts.active, 0);
  await send("queues/capped", { paused: false }, "PUT");
  const { jobs } = await paused;
  assert.equal(jobs.length, 1);
  const capped = next("capped");
  await sleep(50);
  await finish(jobs[0]);
  assert.equal((await capped).jobs.length, 1);

  const { token } = await send("tokens/work", { queues: ["private"], access: ["work"] }, "PUT");
  const revoked = send("next", { queues: ["private"] }, "POST", 403, token);
  await sleep(60);
  await send("tokens/work", { queues: ["other"], access: ["work"] }, "PUT");
  await add("private");
  assert.equal((await revoked).error.code, "forbidden");
  assert.equal((await send("claim", { queues: ["private"] })).jobs.length, 1);

  const cancel = new AbortController();
  const abandoned = fetch(s.url + "/v1/next", {
    method: "POST", headers: { ...s.headers, "Content-Type": "application/json" },
    signal: cancel.signal, body: JSON.stringify({ queues: ["closed"] }),
  });
  await sleep(60);
  cancel.abort();
  await assert.rejects(abandoned, { name: "AbortError" });
  await sleep(150);
  await add("closed");
  assert.equal((await send("claim", { queues: ["closed"] })).jobs.length, 1, "a disconnected waiter got the lease");

  // Fill every waiting slot and one more. Ordinary writes must still get through.
  const waits = Array.from({ length: 129 }, () => exchange(s, "POST", "/v1/next", { queues: ["capacity"] }));
  const refusal = await Promise.race(waits);
  assert.equal(refusal.status, 503);
  assert.equal(JSON.parse(refusal.body).error.code, "overloaded");
  await send("jobs/batch", { jobs: Array.from({ length: 128 }, () => ({ queue: "capacity" })) });
  const accepted = (await Promise.all(waits)).filter(r => r.status === 200);
  assert.equal(accepted.length, 128);
  assert.equal(new Set(accepted.map(r => JSON.parse(r.body).jobs[0].id)).size, 128);

  const shutdown = next("stopping");
  await sleep(100);
  stopped = true;
  await Promise.all([s.stop(), shutdown.then(({ jobs }) => assert.deepEqual(jobs, []))]);
  console.log("ok waiting claims, FIFO, shared commit, caps, timers, rights, disconnect and shutdown");
} finally {
  if (!stopped) await s.stop();
  await rm(dir, { recursive: true, force: true });
}
