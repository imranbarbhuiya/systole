// node apps/systole/tests/http.mjs ./systole
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { binary, eventually, exchange, start } from "./server.mjs";
import { push, clients, crash } from "./integration.mjs";

let s;
async function api(method, path, body, status = 200, code, headers) {
  const r = await exchange(s, method, path, body, headers);
  const label = [method, path, r.status, r.body.slice(0, 200)].join(" ");
  assert.equal(r.status, status, label);
  if (status === 202) return;
  assert.match(r.headers["content-type"], /^application\/json/, label);
  const obj = JSON.parse(r.body);
  if (code) {
    assert.equal(obj.error?.code, code, label);
    assert.ok(obj.error.message.length);
  }
  return obj;
}
const get = (p, ...args) => api("GET", p, undefined, ...args);
const post = (p, ...args) => api("POST", p, ...args);
const put = (p, ...args) => api("PUT", p, ...args);
const enqueue = (queue, options = {}) => post("/v1/jobs", { queue, ...options }, 201);
const claim = async (queue, limit = 1) => (await post("/v1/claim", { queues: [queue], worker: "test", limit })).jobs;
const job = id => "/v1/jobs/" + id;

async function security(dir) {
  for (const path of ["/healthz", "/readyz"]) assert.equal((await get(path)).ok, true);
  const home = await exchange(s, "GET", "/");
  assert.equal(home.status, 200);
  const csp = home.headers["content-security-policy"];
  assert.ok(csp.includes("default-src 'none'") && !csp.includes("unsafe-"));
  for (const [, , text] of home.body.matchAll(/<(script|style)\b[^>]*>([\s\S]*?)<\/\1>/gi)) {
    assert.ok(csp.includes(createHash("sha256").update(text).digest("base64")));
  }
  for (const headers of [{ Host: "evil.test" }, { Origin: "null" }, { Origin: "http://evil.test" }]) {
    await get("/v1/queues", 401, "unauthorized", headers);
  }
  await get("/v1/queues", 200, null, { Origin: s.url });
  await get("/no-such-route", 404, "not_found");
  const bad = (args, pattern) => {
    const r = spawnSync(binary, ["serve", "--addr", "127.0.0.1:0", ...args], {
      cwd: dir, env: { ...process.env, SYSTOLE_TOKEN: "" }, timeout: 3000, encoding: "utf8",
    });
    assert.equal(r.status, 1, r.stderr);
    assert.match(r.stderr, pattern);
  };
  bad([], /lock/i);
  bad(["--addr", "0.0.0.0:0"], /SYSTOLE_TOKEN/);
  for (const body of ["", "{}", "{", "{}{}", '{"queue":"q","x":0}', '{"queue":"q","queue":"r"}', { queue: "q", priority: 101 }]) {
    await post("/v1/jobs", body, 400, "invalid");
  }
  // Two bytes too many with the quotes, and then a body that is too large for anything.
  await post("/v1/jobs", { queue: "q", payload: "a".repeat(1048575) }, 400, "invalid");
  await post("/v1/jobs", { queue: "q", payload: "a".repeat(1048576 + 65536) }, 413, "too_large");
  for (const route of ["/v1/jobs/batch", "/v1/complete"]) {
    await post(route, undefined, 413, "too_large", { "Content-Length": "16777217", Expect: "100-continue" });
  }
  await post("/v1/jobs/batch", { jobs: Array(1001).fill({ queue: "q" }) }, 400, "invalid");
  await post("/v1/jobs/batch", { jobs: [{ queue: "q" }, { queue: "q", priority: 200 }] }, 400, "invalid");
  assert.deepEqual((await get("/v1/jobs?queue=q")).jobs, []);
  await get("/v1/jobs?limit=201", 400, "invalid");
  await get("/v1/jobs?state=typo", 400, "invalid");
  await get(job("invalid"), 400, "invalid");
  await get(job("9999"), 404, "not_found");
  await get("/v1/queues/missing", 404, "not_found");
  await get("/v1/events?queues=,", 400, "invalid");
}

async function locked(dir) {
  const server = await start(dir, "secret");
  try {
    const routes = ["GET /v1/jobs", "GET /v1/jobs/1", "GET /v1/queues", "GET /v1/queues/q", "GET /v1/schedules", "GET /v1/events", "GET /readyz", "GET /metrics",
      "POST /v1/jobs", "POST /v1/jobs/batch", "POST /v1/claim", "POST /v1/complete", "POST /v1/schedules/s/run", "POST /mcp",
      "PUT /v1/queues/q", "PUT /v1/schedules/s", "DELETE /v1/schedules/s", "PUT /v1/jobs/1/steps/a", "POST /v1/jobs/1/signals/a",
      ...["cancel", "retry", "complete", "fail", "heartbeat", "wait", "run", "settle"].map(action => "POST /v1/jobs/1/" + action),
      "POST /v1/jobs/cancel", "POST /v1/jobs/run"];
    for (const route of routes) {
      const [method, path] = route.split(" ");
      for (const Authorization of ["", "secret", "Bearer secre", "Bearer secrets"]) {
        const r = await exchange(server, method, path, method === "GET" ? undefined : {}, { Authorization });
        assert.equal(r.status, 401, route + " with " + JSON.stringify(Authorization));
      }
    }
    for (const path of ["/v1/jobs", "/v1/queues", "/metrics"]) assert.equal((await exchange(server, "GET", path)).status, 200, path);
  } finally {
    await server.stop();
  }
}

async function workflow() {
  const q = "a/b ⚡";
  const path = "/v1/queues/" + encodeURIComponent(q);
  await put(path, { paused: true, max_active: 1, rate_limit: { limit: 50, per_ms: 1000 } });
  const payload = { raw: '<img src=x onerror="oops">', a: [false, null, "😺"] };
  const spec = { name: "send", unique_key: "k", payload };
  const first = await enqueue(q, spec);
  assert.equal(typeof first.id, "string");
  assert.equal(first.duplicate, false);
  assert.deepEqual(await post("/v1/jobs", { queue: q, ...spec }), { id: first.id, duplicate: true, replaced: false });
  assert.deepEqual(await claim(q), []);
  assert.equal((await get(path)).counts.ready, 1);
  await put(path, { paused: false, rate_limit: null });
  await put(path, { rate_limit: { limit: 1, per_ms: 20, x: true } }, 400, "invalid");
  const list = await get("/v1/jobs?limit=1&state=ready&name=send&queue=" + encodeURIComponent(q));
  assert.equal(list.jobs[0].id, first.id);
  assert.equal(list.jobs[0].lease_until, null);
  assert.equal(list.jobs[0].worker, null);
  assert.ok(!("payload" in list.jobs[0]) && !("result" in list.jobs[0]));
  const p = job(first.id);
  assert.deepEqual((await get(p)).payload, payload);
  await post(p + "/retry", {}, 409, "conflict");
  await post("/v1/claim", { queues: [q], lease_ms: 1 }, 400, "invalid");
  const claimed = (await Promise.all([claim(q), claim(q)])).flat();
  assert.equal(claimed.length, 1);
  const [{ lease }] = claimed;
  assert.deepEqual(claimed[0].payload, payload);
  assert.equal((await post(p + "/heartbeat", { lease, progress: 26 })).cancelled, false);
  assert.equal((await get(p)).progress, 26);
  const result = { saved: 91 };
  for (const r of [result, null]) assert.deepEqual(await put(p + "/steps/first", { lease, result: r }), { result });
  assert.equal((await post(p + "/wait", { lease, signal: "paid", timeout_ms: 10000 })).state, "waiting");
  await post(p + "/complete", { lease }, 409, "lease_lost");
  for (const v of [payload, false]) await post(p + "/signals/paid", v);
  const [next] = await claim(q);
  assert.notEqual(next.lease, lease);
  assert.deepEqual(next.steps, [{ key: "first", result }]);
  assert.deepEqual(next.signals, [{ name: "paid", payload }]);
  assert.equal((await post(p + "/fail", { lease: next.lease, error: "bad", retry: false })).state, "failed");
  assert.equal((await get(p)).attempts[0].error, "bad");
  await post(p + "/retry");
  const [active] = await claim(q);
  await post(p + "/cancel");
  assert.equal((await post(p + "/heartbeat", { lease: active.lease })).cancelled, true);
  await post(p + "/cancel", {}, 409, "conflict");
  for (const suffix of ["heartbeat", "wait", "fail", "complete", "cancel", "retry"]) {
    await post(p + "/" + suffix, { bogus: 0 }, 400, "invalid");
  }
  await put(p + "/steps/first", { lease }, 400, "invalid");
  await post(p + "/signals/missing", "{", 400, "invalid");
  assert.match((await exchange(s, "GET", "/metrics")).body, /systole_jobs\{.*cancelled.*\} 1/);
}

async function groups() {
  const queue = "groups", path = "/v1/queues/" + queue;
  const group = "a/b ⚡", filter = "/v1/jobs?queue=groups&group=" + encodeURIComponent(group);
  await get("/v1/jobs?group=a", 400, "invalid");
  for (const bad of ["", null, 4, "x\u0085", "é".repeat(101)]) {
    await post("/v1/jobs/batch", { jobs: [{ queue }, { queue, group: bad }] }, 400, "invalid");
  }
  for (const n of [-1, 1000001, 1.5, "1", null]) {
    await put(path, { max_active_per_group: n }, 400, "invalid");
  }
  await get(path, 404, "not_found");
  const a = await enqueue(queue, { group });
  assert.equal((await get(path)).max_active_per_group, 0);
  const [first] = await claim(queue);
  assert.equal(first.group, group);
  const { jobs: [b, c, d] } = await post("/v1/jobs/batch", { jobs: [
    { queue, group }, { queue, group: "other" }, { queue },
  ] });
  await put(path, { max_active_per_group: 1 });
  assert.equal((await get(path)).max_active_per_group, 1);
  const eligible = await claim(queue, 9);
  assert.deepEqual(eligible.map(j => [j.id, j.group]), [[c.id, "other"], [d.id, null]]);
  assert.equal((await get(job(d.id))).group, null);
  assert.equal((await get(path)).counts.ready, 1);
  assert.deepEqual((await get(filter)).jobs.map(j => j.id), [b.id, a.id]);
  assert.deepEqual((await get(filter + "&before=" + b.id + "&limit=1")).jobs.map(j => j.id), [a.id]);
  assert.equal((await get(filter + "&state=ready")).jobs[0].group, group);
  const late = await enqueue(queue, { group, priority: 99 });
  assert.deepEqual(await claim(queue), []);
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), 5000);
  try {
    const stream = await fetch(s.url + "/v1/events?queues=groups", { signal: ctrl.signal });
    await post(job(a.id) + "/complete", { lease: first.lease });
    let events = "";
    for await (const chunk of stream.body) {
      events += Buffer.from(chunk).toString();
      if (/event: *ready/.test(events)) break;
    }
    assert.match(events, /event: *ready/);
  } finally {
    ctrl.abort();
    clearTimeout(timer);
  }
  assert.deepEqual((await claim(queue, 9)).map(j => j.id), [late.id]);
  await put(path, { max_active_per_group: 0 });
  assert.equal((await claim(queue))[0].id, b.id);
}

async function batches() {
  const jobs = Array.from({ length: 12 }, (_, i) => ({ queue: "loop", payload: i }));
  const created = (await post("/v1/jobs/batch", { jobs })).jobs;
  assert.equal(created.length, jobs.length);
  const page = await get("/v1/jobs?queue=loop&before=" + created.at(-1).id);
  assert.equal(page.jobs[0].id, created.at(-2).id);
  const items = await claim("loop", 4);
  assert.equal(items.length, 4);
  const done = items.map(({ id, lease, payload }) => ({ id, lease, result: [payload] }));
  done.push(done[0]);
  const { results } = await post("/v1/complete", { jobs: done });
  assert.equal(results[4].error.code, "lease_lost");
  assert.deepEqual(results.slice(0, 4), Array(4).fill({ ok: true }));
  await post("/v1/complete", { jobs: [{ id: 1 }] }, 400, "invalid");
  for (let i = 4; i < jobs.length; i++) {
    const [j] = await claim("loop");
    assert.equal(j.payload, i);
    assert.deepEqual(await post(job(j.id) + "/complete", { lease: j.lease, result: [i] }), { state: "completed" });
    assert.deepEqual((await get(job(j.id))).result, [i]);
  }
  assert.equal((await get("/v1/queues/loop")).counts.completed, 12);
}

async function events() {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), 5000);
  try {
    for (const query of ["jobs=1", "jobs=true&jobs=true", "queues=q&queues=r"]) {
      await get("/v1/events?" + query, 400, "invalid");
    }
    const worker = await fetch(s.url + "/v1/events?queues=listen", { signal: ctrl.signal });
    const stream = await fetch(s.url + "/v1/events?queues=listen,second&jobs=true", { signal: ctrl.signal });
    assert.equal(stream.status, 200);
    assert.match(stream.headers.get("content-type"), /text\/event-stream/);
    await enqueue("other");
    const { id } = await enqueue("listen", { delay_ms: 120 });
    assert.equal((await get(job(id))).state, "scheduled");
    let text = "";
    for await (const chunk of stream.body) {
      text += Buffer.from(chunk).toString();
      if (/event: *ready/.test(text) && /event: *job/.test(text) && text.includes('"queue":"listen"')) break;
    }
    assert.match(text, /"state":"scheduled"/);
    assert.ok(!text.includes("other") && text.includes('"id":"' + id + '"'), text);
    await post(job(id) + "/cancel");
    let hints = "";
    for await (const chunk of worker.body) {
      hints += Buffer.from(chunk).toString();
      if (/event: *cancelled/.test(hints)) break;
    }
    assert.match(hints, /event: *ready/);
    assert.doesNotMatch(hints, /event: *job/);
    assert.ok(hints.includes(JSON.stringify({id,queue:"listen"})), hints);
  } finally {
    ctrl.abort();
    clearTimeout(timer);
  }
}

async function listFilters() {
  const q = "filters";
  const future = await enqueue(q, { delay_ms: 60000 });
  const now = await enqueue(q);
  const list = async state => (await get("/v1/jobs?queue=" + q + "&state=" + state)).jobs;
  assert.deepEqual((await list("scheduled")).map(j => j.id), [future.id]);
  assert.deepEqual((await list("ready")).map(j => j.id), [now.id, future.id]);
  const [j] = await claim(q);
  const error = "🍋".repeat(1002);
  await post(job(j.id) + "/fail", { lease: j.lease, error, retry: false });
  assert.equal((await list("failed"))[0].error, "🍋".repeat(1000));
  assert.equal((await get(job(j.id))).error, error);
}

// Completing must not read the other running jobs. It once did, and took 30 times longer here.
async function manyRunning() {
  const queue = "running";
  const complete = async () => {
    await post("/v1/jobs/batch", { jobs: Array(20).fill({ queue }) });
    const { jobs } = await post("/v1/claim", { queues: [queue], limit: 20 });
    const start = performance.now();
    await post("/v1/complete", { jobs: jobs.map(({ id, lease }) => ({ id, lease })) });
    return performance.now() - start;
  };
  const best = async () => Math.min(await complete(), await complete(), await complete());
  const alone = await best();
  for (let i = 0; i < 4; i++) {
    await post("/v1/jobs/batch", { jobs: Array(1000).fill({ queue }) });
    await post("/v1/claim", { queues: [queue], limit: 1000, lease_ms: 600000 });
  }
  const crowded = await best();
  assert.ok(crowded < alone * 8, `20 completions took ${alone} ms, and ${crowded} ms next to 4000 running jobs`);
}

async function timers() {
  const queue = "timers";
  const { id } = await enqueue(queue, { max_attempts: 2, backoff: { kind: "fixed", base_ms: 5 } });
  const p = job(id);
  const { jobs: [lease] } = await post("/v1/claim", { queues: [queue], lease_ms: 1000 });
  await eventually(async () => (await get(p)).state === "ready");
  const [again] = await claim(queue);
  assert.equal(again.attempt, 2);
  await post(p + "/complete", { lease: lease.lease }, 409, "lease_lost");
  await post(p + "/wait", { lease: again.lease, timeout_ms: 50 });
  await eventually(async () => (await get(p)).state === "ready");
  const [resumed] = await claim(queue);
  assert.equal(resumed.attempt, 2);
  await post(p + "/complete", { lease: resumed.lease });
  const timer = "/v1/schedules/seconds";
  await put(timer, { every_ms: 1000, job: { queue } });
  await eventually(async () => (await get("/v1/queues/" + queue)).counts.ready > 0);
  const row = (await get("/v1/schedules")).schedules.find(x => x.name === "seconds");
  assert.equal(typeof row.last_job, "string");
  await api("DELETE", timer);
}

async function schedules() {
  const p = "/v1/schedules/daily";
  await put(p, { cron: "@daily", timezone: "UTC", job: { queue: "scheduled", group: "team" }, paused: true });
  const row = (await get("/v1/schedules")).schedules[0];
  assert.equal(row.name, "daily");
  assert.equal(row.job.group, "team");
  assert.equal(row.last_job, null);
  // Editing a schedule reuses the job template returned by the API.
  await put(p, { cron: row.cron, timezone: row.timezone, job: row.job, paused: true });
  await post(p + "/run");
  assert.equal((await get("/v1/queues/scheduled")).counts.ready, 1);
  assert.equal((await claim("scheduled"))[0].group, "team");
  await put(p, { every_ms: 999, job: { queue: "x" } }, 400, "invalid");
  await api("DELETE", p);
  await api("DELETE", p, undefined, 404, "not_found");
  await post(p + "/run", {}, 404, "not_found");
  assert.deepEqual((await get("/v1/schedules")).schedules, []);
}

const dir = await mkdtemp(join(tmpdir(), "systole-"));
try {
  s = await start(dir);
  try {
    for (const test of [security, workflow, groups, batches, events, schedules, listFilters, timers, manyRunning]) {
      await test(dir);
      console.log("ok", test.name);
    }
    await push({ put, get, enqueue, job });
    console.log("ok push");
  } finally {
    await s.stop();
  }
  await locked(dir);
  console.log("ok locked");
  await clients(dir);
  console.log("ok CLI, auth and MCP");
  await crash(dir);
} finally {
  await rm(dir, { recursive: true, force: true });
}
