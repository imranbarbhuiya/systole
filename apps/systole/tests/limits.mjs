// node apps/systole/tests/limits.mjs ./systole
// Exactly 1 MiB must fit wherever a job takes data, and one byte more must not. Also traceparent.
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eventually, exchange, start } from "./server.mjs";

const dir = await mkdtemp(join(tmpdir(), "systole-limits-"));
const s = await start(dir);
const trace = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
const full = "a".repeat(1048576 - 2), over = full + "a";
const call = (method, path, body) => exchange(s, method, "/v1/" + path, body);
async function api(method, path, body) {
  const r = await call(method, path, body);
  assert.ok(r.status < 300, `${method} ${path} ${r.status} ${r.body.slice(0, 200)}`);
  return JSON.parse(r.body);
}
const get = path => api("GET", path);
async function claim(queue) {
  const { jobs: [job] } = await api("POST", "claim", { queues: [queue], lease_ms: 60000 });
  return job;
}
/// The same request with a byte too many is refused and changes nothing, and then it works.
async function edge(method, path, body) {
  const refused = await call(method, path, body(over));
  assert.equal(refused.status, 400, path + refused.body.slice(0, 200));
  assert.match(JSON.parse(refused.body).error.message, /1 MiB/);
  return api(method, path, body(full));
}

const seen = [];
const receiver = createServer((req, res) => {
  req.resume();
  req.on("end", () => { seen.push(req.headers); res.end(JSON.stringify(full)); });
}).listen(0, "127.0.0.1");
await once(receiver, "listening");
try {
  // The longest names around it, and every other field.
  const name = "\u{1f525}".repeat(50), around = {
    queue: name, group: name, name, priority: -100, delay_ms: 0, max_attempts: 1000, backoff: { kind: "exponential", base_ms: 1000, max_ms: 3600000 },
    unique_key: name, unique_for_ms: 86400000, on_duplicate: "replace", on_lost: "hold", traceparent: trace,
  };
  const { id } = await edge("POST", "jobs", payload => ({ ...around, payload }));
  assert.equal((await get("jobs/" + id)).payload, full);
  const a = await claim(name);
  assert.equal(a.payload, full);
  assert.equal(a.traceparent, trace);
  assert.deepEqual(await edge("PUT", `jobs/${id}/steps/one`, result => ({ lease: a.lease, result })), { result: full });
  await edge("POST", `jobs/${id}/signals/go`, v => JSON.stringify(v));
  await edge("POST", `jobs/${id}/complete`, result => ({ lease: a.lease, result }));
  const done = await get("jobs/" + id);
  assert.ok(done.result === full && done.steps[0].result === full && done.signals[0].payload === full);

  await edge("POST", "jobs/batch", payload => ({ jobs: [{ queue: "b", payload, traceparent: trace }], then: { job: { queue: "c", traceparent: trace } } }));
  const b = await claim("b");
  assert.ok(b.payload === full && b.traceparent === trace);
  // A batch answers for each job by itself.
  const finish = async result => (await api("POST", "complete", { jobs: [{ id: b.id, lease: b.lease, result }] })).results[0];
  assert.equal((await finish(over)).error.code, "invalid");
  assert.deepEqual(await finish(full), { ok: true });
  assert.equal((await claim("c")).traceparent, trace);
  await api("POST", "jobs", { queue: "h" });
  const h = await claim("h");
  await api("POST", `jobs/${h.id}/fail`, { lease: h.lease, error: "?", hold: true });
  await edge("POST", `jobs/${h.id}/settle`, result => ({ result }));
  assert.ok((await get("jobs/" + h.id)).result === full);

  // Over MCP too, where the payload stands deeper.
  const mcp = async args => JSON.parse((await exchange(s, "POST", "/mcp", { jsonrpc: "2.0", id: 1, method: "tools/call", params: { name: "enqueue_job", arguments: args } })).body).result;
  assert.equal((await mcp({ queue: "m", payload: full, traceparent: trace })).isError, false);
  assert.equal((await mcp({ queue: "m", payload: over })).isError, true);
  assert.equal((await claim("m")).traceparent, trace);

  // A webhook gets the header, and its answer may be as large.
  await api("PUT", "queues/hook", { push: { url: `http://127.0.0.1:${receiver.address().port}/`, secret: "whsec_YWJj" } });
  const hook = await api("POST", "jobs", { queue: "hook", payload: full, traceparent: trace });
  await eventually(async () => (await get("jobs/" + hook.id)).state === "completed");
  assert.equal((await get("jobs/" + hook.id)).result, full);
  const plain = await api("POST", "jobs", { queue: "hook" });
  await eventually(async () => (await get("jobs/" + plain.id)).state === "completed");
  assert.deepEqual(seen.map(h => h.traceparent), [trace, undefined]);
  assert.equal((await get("jobs/" + plain.id)).traceparent, null);

  for (const traceparent of ["", trace.toUpperCase(), trace + "-01", "ff" + trace.slice(2), null, 1]) {
    assert.equal((await call("POST", "jobs", { queue: "q", traceparent })).status, 400);
  }
  assert.equal((await call("PUT", "schedules/s", { every_ms: 60000, job: { queue: "q", traceparent: trace } })).status, 400);
  const large = await call("POST", "jobs", { queue: "q", payload: "a".repeat(1048576 + 65536) });
  assert.deepEqual([large.status, JSON.parse(large.body).error.code], [413, "too_large"]);
  console.log("ok limits and traceparent");
} finally {
  receiver.close();
  receiver.closeAllConnections();
  try { await s.stop(); } finally { await rm(dir, { recursive: true, force: true }); }
}
