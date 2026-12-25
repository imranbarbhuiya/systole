// node apps/systole/tests/outcomes.mjs ./systole
// Held jobs, unique keys, jobs run by hand and jobs that wait for others, over HTTP.
import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { eventually, exchange, start } from "./server.mjs";

const dir = await mkdtemp(join(tmpdir(), "systole-outcomes-"));
let s;
async function api(method, path, body, status = 200, code) {
  const r = await exchange(s, method, "/v1/" + path, body);
  const label = [method, path, r.status, r.body.slice(0, 200)].join(" ");
  assert.equal(r.status, status, label);
  const obj = JSON.parse(r.body);
  if (code) assert.equal(obj.error?.code, code, label);
  return obj;
}
const get = (path, ...rest) => api("GET", path, undefined, ...rest);
const post = (path, ...rest) => api("POST", path, ...rest);
const put = (path, ...rest) => api("PUT", path, ...rest);
const add = (queue, more = {}) => post("jobs", { queue, ...more }, 201);
const claim = async (queue, more = {}) => (await post("claim", { queues: [queue], ...more })).jobs;
const state = async id => (await get("jobs/" + id)).state;
const counts = async queue => (await get("queues/" + queue)).counts;

async function refill() {
  const queue = "refill";
  await put("queues/refill", { max_active: 1 });
  const first = await add(queue);
  const second = await add(queue, { priority: 1, after: { jobs: [first.id] } });
  const third = await add(queue);
  const [{ id, lease }] = await claim(queue);
  const jobs = [{ id, lease, result: 42 }];
  const next = { queues: [queue], worker: "next", limit: 1, lease_ms: 30_000 };
  await post("complete", { jobs, claim: { ...next, limit: 0 } }, 400, "invalid");
  assert.equal(await state(id), "active");
  const answer = await post("complete", { jobs, claim: next });
  assert.deepEqual(answer.results, [{ ok: true }]);
  assert.deepEqual(answer.jobs.map(j => j.id), [second.id]);
  assert.equal((await get("jobs/" + id)).result, 42);
  const done = { id: second.id, lease: answer.jobs[0].lease };
  const partial = await post("complete", { jobs: [done, ...jobs], claim: next });
  assert.deepEqual(partial.results[0], { ok: true });
  assert.equal(partial.results[1].error.code, "lease_lost");
  assert.equal(partial.jobs, undefined);
  assert.equal(await state(second.id), "completed");
  assert.equal(await state(third.id), "ready");
}

async function hold() {
  for (const on_lost of ["no", null, true]) await post("jobs", { queue: "hold", on_lost }, 400, "invalid");
  assert.equal((await get("jobs/" + (await add("plain")).id)).on_lost, "retry");
  const { id } = await add("hold", { on_lost: "hold" });
  const [{ lease, on_lost }] = await claim("hold", { lease_ms: 1000 });
  assert.equal(on_lost, "hold");
  assert.equal((await claim("plain"))[0].on_lost, "retry");
  await eventually(async () => (await state(id)) === "held");
  const held = await get("jobs/" + id);
  assert.deepEqual([held.on_lost, held.finished_at, held.lease_until, held.error, held.attempts.length], ["hold", null, null, "lease expired", 1]);
  assert.equal((await counts("hold")).held, 1);
  assert.deepEqual((await get("jobs?state=held&queue=hold")).jobs.map(j => j.id), [id]);
  // Its worker was only slow.
  assert.equal((await post(`jobs/${id}/heartbeat`, { lease })).cancelled, false);
  assert.equal(await state(id), "active");
  for (const other of [{ retry: true }, { retry: false }, { retry_in_ms: 5 }]) {
    await post(`jobs/${id}/fail`, { lease, error: "?", hold: true, ...other }, 400, "invalid");
  }
  assert.deepEqual(await post(`jobs/${id}/fail`, { lease, error: "sent, no answer", hold: true }), { state: "held" });
  // A heartbeat that was still on its way.
  await post(`jobs/${id}/heartbeat`, { lease }, 409, "lease_lost");
  assert.equal(await state(id), "held");
  await post(`jobs/${id}/settle`, "{", 400, "invalid");
  await post(`jobs/${id}/settle`, { lease }, 400, "invalid");
  assert.deepEqual(await post(`jobs/${id}/settle`, { result: [1] }), { state: "completed" });
  assert.deepEqual((await get("jobs/" + id)).result, [1]);
  await post(`jobs/${id}/settle`, undefined, 409, "conflict");
  await post(`jobs/${id}/complete`, { lease }, 409, "lease_lost");
  await post("jobs/9999/settle", undefined, 404, "not_found");
}

async function keys() {
  const spec = { queue: "keys", unique_key: "k", delay_ms: 60000, payload: 1 };
  for (const bad of [{ queue: "keys", on_duplicate: "keep" }, { ...spec, on_duplicate: "no" }, { ...spec, on_duplicate: null }]) await post("jobs", bad, 400, "invalid");
  const { id, ...rest } = await post("jobs", { ...spec, on_duplicate: "replace" }, 201);
  assert.deepEqual(rest, { duplicate: false, replaced: false });
  assert.deepEqual(await post("jobs", { ...spec, payload: 2 }), { id, duplicate: true, replaced: false });
  assert.deepEqual(await post("jobs", { ...spec, payload: 3, name: "new", on_duplicate: "replace" }), { id, duplicate: true, replaced: true });
  const [job] = (await get("jobs?queue=keys&unique_key=k")).jobs;
  assert.deepEqual([job.id, job.name, (await get("jobs/" + id)).payload], [id, "new", 3]);
  assert.deepEqual((await get("jobs?queue=keys&unique_key=other")).jobs, []);
  await get("jobs?unique_key=k", 400, "invalid");
  const by = { queue: "keys", unique_key: "k" };
  assert.deepEqual(await post("jobs/run", by), { state: "ready" });
  assert.deepEqual(await post("jobs/run", by), { state: "ready" });
  assert.deepEqual((await claim("keys")).map(j => j.id), [id]);
  await post("jobs/run", by, 409, "conflict");
  assert.deepEqual(await post("jobs", { ...spec, on_duplicate: "replace" }), { id, duplicate: true, replaced: false });
  assert.deepEqual(await post("jobs/cancel", by), { state: "cancelled" });
  await post("jobs/cancel", by, 404, "not_found");
  await post("jobs/cancel", { queue: "keys" }, 400, "invalid");
  const { id: later } = await add("keys", { delay_ms: 60000 });
  assert.deepEqual(await post(`jobs/${later}/run`), { state: "ready" });
  const { jobs } = await post("jobs/batch", { jobs: [{ ...spec }, { ...spec, on_duplicate: "replace" }] });
  assert.deepEqual(jobs.map(j => j.replaced), [false, true]);
}

async function after() {
  const a = (await add("after")).id, b = (await add("after")).id;
  for (const bad of [{ jobs: [] }, { jobs: [1] }, { jobs: ["0"] }, {}, { jobs: [a], when: "started" }, { jobs: [a], x: 1 }, { jobs: ["9999"] }, null]) {
    await post("jobs", { queue: "next", after: bad }, 400, "invalid");
  }
  await post("jobs", { queue: "next", after: { jobs: [a] }, delay_ms: 5 }, 400, "invalid");
  const { id } = await add("next", { after: { jobs: [b, a, b] } });
  assert.deepEqual((await get("jobs/" + id)).after, [{ id: a, state: "ready", waiting: true }, { id: b, state: "ready", waiting: true }]);
  assert.equal((await get("jobs/" + a)).after, null);
  assert.equal((await counts("next")).blocked, 1);
  assert.deepEqual((await get("jobs?state=blocked")).jobs.map(j => j.id), [id]);
  for (const action of ["run", "retry", "settle"]) await post(`jobs/${id}/${action}`, undefined, 409, "conflict");
  const stream = await fetch(s.url + "/v1/events?queues=next");
  for (const j of await claim("after", { limit: 9 })) {
    assert.equal(j.after, null);
    await post(`jobs/${j.id}/complete`, { lease: j.lease });
  }
  let text = "";
  for await (const chunk of stream.body) if ((text += Buffer.from(chunk)).includes("event: ready")) break;
  assert.deepEqual((await claim("next"))[0].after, [{ id: a, state: "completed", waiting: false }, { id: b, state: "completed", waiting: false }]);

  const { jobs, then } = await post("jobs/batch", { jobs: Array(3).fill({ queue: "many" }), then: { job: { queue: "last" }, when: "finished" } });
  assert.deepEqual([jobs.length, then.duplicate, then.replaced, await state(then.id)], [3, false, false, "blocked"]);
  for (const j of jobs) await post(`jobs/${j.id}/cancel`);
  assert.deepEqual((await claim("last"))[0].after, jobs.map(j => ({ id: j.id, state: "cancelled", waiting: false })));
  assert.ok(!("then" in await post("jobs/batch", { jobs: [{ queue: "many" }] })));
  for (const bad of [null, {}, { job: { queue: "last" }, x: 1 }, { job: { queue: "last", delay_ms: 1 } }, { job: { queue: "last", after: { jobs: [a] } } }]) {
    await post("jobs/batch", { jobs: [{ queue: "many" }], then: bad }, 400, "invalid");
  }
}

async function schedules() {
  const job = { queue: "timed", unique_key: "k", on_duplicate: "replace", on_lost: "hold", payload: 1 };
  await put("schedules/s", { every_ms: 60000, job });
  const row = (await get("schedules")).schedules[0].job;
  assert.deepEqual([row.on_duplicate, row.on_lost], ["replace", "hold"]);
  await put("schedules/s", { every_ms: 60000, job: row });
  await put("schedules/s", { every_ms: 60000, job: { ...job, after: { jobs: ["1"] } } }, 400, "invalid");
  await put("schedules/s", { every_ms: 60000, job: { queue: "a\\b" } }, 400, "invalid");
  await post("jobs", { queue: "a\\b" }, 400, "invalid");
}

// Wake-ups go on after the transaction that ended the job, also when the server dies in between.
async function crash() {
  const { id } = await add("first");
  const jobs = Array(1000).fill({ queue: "crowd", after: { jobs: [id] } });
  await post("jobs/batch", { jobs });
  await post("jobs", { queue: "crowd", after: { jobs: [id] } }, 409, "conflict");
  const [{ lease }] = await claim("first");
  await post(`jobs/${id}/complete`, { lease });
  await s.stop("SIGKILL");
  s = await start(dir);
  await eventually(async () => (await counts("crowd")).ready === 1000);
  assert.equal((await counts("crowd")).blocked, 0);
}

async function pushes() {
  const seen = [], waiting = new Map();
  const webhook = createServer((req, res) => {
    req.resume();
    seen.push(req.headers["webhook-id"]);
    waiting.set(req.headers["webhook-id"], res);
  }).listen(0, "127.0.0.1");
  await once(webhook, "listening");
  try {
    const url = "http://127.0.0.1:" + webhook.address().port;
    for (const queue of ["one", "two"]) await put("queues/" + queue, { push: { url, secret: "whsec_YWJj" } });
    // Any status is an answer, so this is an ordinary failure.
    const no = await add("one", { on_lost: "hold", max_attempts: 1 });
    await eventually(() => waiting.has(no.id));
    waiting.get(no.id).writeHead(500).end();
    await eventually(async () => (await state(no.id)) === "failed");
    const hold = await add("one", { on_lost: "hold" }), plain = await add("two");
    // Nothing answers there, so this one is still connecting when the server stops.
    await put("queues/three", { push: { url: "http://192.0.2.1", secret: "whsec_YWJj" } });
    const unsent = await add("three", { on_lost: "hold" });
    await eventually(async () => waiting.has(hold.id) && waiting.has(plain.id) && (await get("jobs/" + unsent.id)).attempt === 1);
    await s.stop();
    s = await start(dir);
    const job = await get("jobs/" + hold.id);
    assert.deepEqual([job.state, job.error, job.attempts.length], ["held", "Webhook delivery failed: the server stopped before the answer came", 1]);
    assert.notEqual(await state(unsent.id), "held");
    await eventually(() => seen.filter(id => id === plain.id).length === 2);
    waiting.get(plain.id).end("{}");
    await eventually(async () => (await state(plain.id)) === "completed");
    await sleep(200);
    assert.equal(seen.filter(id => id === hold.id).length, 1);
    assert.deepEqual(await post(`jobs/${hold.id}/retry`), { state: "ready" });
    await eventually(() => seen.filter(id => id === hold.id).length === 2);
    waiting.get(hold.id).end("[7]");
    await eventually(async () => (await state(hold.id)) === "completed");
  } finally {
    webhook.closeAllConnections();
    webhook.close();
  }
}

try {
  s = await start(dir);
  for (const test of [refill, hold, keys, after, schedules, crash, pushes]) {
    await test();
    console.log("ok", test.name);
  }
} finally {
  try { await s?.stop(); } finally { await rm(dir, { recursive: true, force: true }); }
}
